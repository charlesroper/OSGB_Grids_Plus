"""Shared GitHub Releases and Issues adapter for pipeline scripts."""

from __future__ import annotations

import json
import subprocess
import tempfile
import time
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Protocol

from pipeline_common import (
    DEFAULT_REPO,
    RELEASE_TAG,
    STAGING_RELEASE_TAG,
    sha256_file,
)

CommandRunner = Callable[..., subprocess.CompletedProcess[str]]
LARGE_ASSET_THRESHOLD_BYTES = 25 * 1024 * 1024


class GitHubAdapter(Protocol):
    """Domain-level interface for GitHub Release and Issue operations."""

    def ensure_release(self, release_tag: str, *, prerelease: bool = False) -> None: ...

    def list_release_tags(self) -> list[str]: ...

    def upload_release_assets(
        self,
        paths: list[Path],
        *,
        release_tag: str = RELEASE_TAG,
        large_asset_threshold: int | None = None,
        create_if_missing: bool = False,
    ) -> None: ...

    def promote_staging_assets(
        self,
        *,
        staging_tag: str = STAGING_RELEASE_TAG,
        target_tag: str = RELEASE_TAG,
    ) -> dict[str, Any]: ...

    def publish_latest_release(
        self,
        *,
        tag: str,
        notes: str,
        assets: list[Path],
    ) -> str: ...

    def upsert_pipeline_alert(
        self,
        *,
        alert_key: str,
        title: str,
        body: str,
    ) -> str: ...


class GitHubCLIAdapter:
    """Production adapter backed by the gh CLI and curl."""

    def __init__(self, *, repo: str = DEFAULT_REPO, runner: CommandRunner | None = None) -> None:
        self.repo = repo
        self.runner: CommandRunner = subprocess.run if runner is None else runner

    def ensure_release(self, release_tag: str, *, prerelease: bool = False) -> None:
        view_res = self.runner(
            ["gh", "release", "view", release_tag, "--repo", self.repo],
            check=False,
            capture_output=True,
            text=True,
        )
        if view_res.returncode == 0:
            return
        cmd = [
            "gh",
            "release",
            "create",
            release_tag,
            "--repo",
            self.repo,
            "--latest=false",
            "--title",
            release_tag,
            "--notes",
            "Automated staging cache for open monthly boundary sync PRs.",
        ]
        if prerelease:
            cmd.append("--prerelease")
        self.runner(cmd, check=True)

    def upload_release_assets(
        self,
        paths: list[Path],
        *,
        release_tag: str = RELEASE_TAG,
        large_asset_threshold: int | None = None,
        create_if_missing: bool = False,
    ) -> None:
        if not paths:
            return
        if create_if_missing:
            self.ensure_release(
                release_tag,
                prerelease=(release_tag != RELEASE_TAG),
            )
        threshold = (
            LARGE_ASSET_THRESHOLD_BYTES if large_asset_threshold is None else large_asset_threshold
        )
        has_large = any(p.stat().st_size > threshold for p in paths)

        release_id: int | None = None
        existing_assets: dict[str, tuple[int, str | None]] = {}
        token: str | None = None
        if has_large:
            rel_res = self.runner(
                ["gh", "api", f"repos/{self.repo}/releases/tags/{release_tag}"],
                check=False,
                capture_output=True,
                text=True,
            )
            if rel_res.returncode != 0:
                # The tags endpoint omits draft releases; resolve the draft by database id.
                view_res = self.runner(
                    [
                        "gh",
                        "release",
                        "view",
                        release_tag,
                        "--repo",
                        self.repo,
                        "--json",
                        "databaseId",
                    ],
                    check=True,
                    capture_output=True,
                    text=True,
                )
                draft_id = int(json.loads(view_res.stdout)["databaseId"])
                rel_res = self.runner(
                    ["gh", "api", f"repos/{self.repo}/releases/{draft_id}"],
                    check=True,
                    capture_output=True,
                    text=True,
                )
            release_data = json.loads(rel_res.stdout)
            release_id = int(release_data["id"])
            existing_assets = {
                asset["name"]: (int(asset["id"]), asset.get("digest"))
                for asset in release_data.get("assets", [])
            }
            tok_res = self.runner(
                ["gh", "auth", "token"],
                check=True,
                capture_output=True,
                text=True,
            )
            token = tok_res.stdout.strip()

        for path in paths:
            if path.stat().st_size <= threshold:
                print(
                    f"  Uploading {path.name} to {release_tag} via gh release upload...",
                    flush=True,
                )
                self.runner(
                    [
                        "gh",
                        "release",
                        "upload",
                        release_tag,
                        str(path),
                        "--repo",
                        self.repo,
                        "--clobber",
                    ],
                    check=True,
                )
                continue

            assert release_id is not None and token is not None
            if path.name in existing_assets:
                asset_id, remote_digest = existing_assets[path.name]
                if remote_digest == f"sha256:{sha256_file(path)}":
                    print(
                        f"  {path.name} already up-to-date on {release_tag} (SHA-256 match); skipping upload.",
                        flush=True,
                    )
                    continue
                self.runner(
                    [
                        "gh",
                        "api",
                        "-X",
                        "DELETE",
                        f"repos/{self.repo}/releases/assets/{asset_id}",
                    ],
                    check=True,
                    capture_output=True,
                    text=True,
                )
            content_type = (
                "application/json" if path.suffix == ".json" else "application/octet-stream"
            )
            upload_url = (
                f"https://uploads.github.com/repos/{self.repo}/releases/{release_id}/assets"
                f"?name={urllib.parse.quote(path.name)}"
            )
            size_mb = path.stat().st_size / (1024 * 1024)
            print(
                f"  Uploading {path.name} ({size_mb:.1f} MB) to {release_tag} via HTTP/1.1...",
                flush=True,
            )
            t0 = time.perf_counter()
            try:
                self.runner(
                    [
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
                        f"Authorization: Bearer {token}",
                        "-H",
                        f"Content-Type: {content_type}",
                        "--data-binary",
                        f"@{path}",
                        upload_url,
                    ],
                    check=True,
                    capture_output=True,
                    text=True,
                )
            except subprocess.CalledProcessError as exc:
                stderr = (exc.stderr or "").strip()
                raise RuntimeError(
                    f"HTTP/1.1 upload failed for {path.name} (exit {exc.returncode}): {stderr}"
                ) from None
            print(f"  Uploaded {path.name} in {time.perf_counter() - t0:.1f}s", flush=True)

    def list_release_tags(self) -> list[str]:
        # shortcut: caps release tag lookup at 100 most recent releases; paginate via gh api if >100 releases exist in history
        res = self.runner(
            ["gh", "release", "list", "--repo", self.repo, "--limit", "100", "--json", "tagName"],
            check=True,
            capture_output=True,
            text=True,
        )
        items = json.loads(res.stdout or "[]")
        return [str(item["tagName"]) for item in items if "tagName" in item]

    def promote_staging_assets(
        self,
        *,
        staging_tag: str = STAGING_RELEASE_TAG,
        target_tag: str = RELEASE_TAG,
    ) -> dict[str, Any]:
        staging_res = self.runner(
            ["gh", "api", f"repos/{self.repo}/releases/tags/{staging_tag}"],
            check=False,
            capture_output=True,
            text=True,
        )
        if staging_res.returncode != 0:
            return {"status": "no_staging_release", "promoted": [], "skipped": []}

        staging_assets = json.loads(staging_res.stdout).get("assets", [])
        if not staging_assets:
            return {"status": "empty_staging_release", "promoted": [], "skipped": []}

        target_res = self.runner(
            ["gh", "api", f"repos/{self.repo}/releases/tags/{target_tag}"],
            check=True,
            capture_output=True,
            text=True,
        )
        target_digests = {
            asset["name"]: asset.get("digest")
            for asset in json.loads(target_res.stdout).get("assets", [])
        }

        skipped: list[str] = []
        to_promote: list[dict[str, Any]] = []
        for asset in staging_assets:
            name = str(asset["name"])
            digest = asset.get("digest")
            if digest and target_digests.get(name) == digest:
                skipped.append(name)
            else:
                to_promote.append(asset)

        promoted: list[str] = []
        if to_promote:
            with tempfile.TemporaryDirectory() as tmpdir:
                tmp_root = Path(tmpdir)
                paths_to_upload: list[Path] = []
                for asset in to_promote:
                    name = str(asset["name"])
                    url = str(asset["browser_download_url"])
                    dst = tmp_root / name
                    print(f"Downloading staged {name} from {staging_tag}...", flush=True)
                    self.runner(["curl", "-fsSL", "-o", str(dst), url], check=True)
                    paths_to_upload.append(dst)
                    promoted.append(name)
                self.upload_release_assets(paths_to_upload, release_tag=target_tag)

        return {"status": "ok", "promoted": promoted, "skipped": skipped}

    def publish_latest_release(
        self,
        *,
        tag: str,
        notes: str,
        assets: list[Path],
    ) -> str:
        create_res = self.runner(
            [
                "gh",
                "release",
                "create",
                tag,
                "--repo",
                self.repo,
                "--draft",
                "--title",
                tag,
                "--notes",
                notes,
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        release_url = create_res.stdout.strip()
        try:
            self.upload_release_assets(assets, release_tag=tag)
        except Exception:
            # Draft tags may not exist yet, so --cleanup-tag can exit non-zero after deleting.
            self.runner(
                [
                    "gh",
                    "release",
                    "delete",
                    tag,
                    "--repo",
                    self.repo,
                    "--yes",
                    "--cleanup-tag",
                ],
                check=False,
                capture_output=True,
                text=True,
            )
            raise
        self.runner(
            [
                "gh",
                "release",
                "edit",
                tag,
                "--repo",
                self.repo,
                "--draft=false",
                "--latest",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        self.runner(
            ["gh", "release", "edit", RELEASE_TAG, "--repo", self.repo, "--latest=false"],
            check=False,
            capture_output=True,
            text=True,
        )
        return release_url

    def upsert_pipeline_alert(
        self,
        *,
        alert_key: str,
        title: str,
        body: str,
    ) -> str:
        label_res = self.runner(
            [
                "gh",
                "label",
                "list",
                "--repo",
                self.repo,
                "--search",
                "pipeline-alert",
                "--json",
                "name",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        labels = json.loads(label_res.stdout or "[]")
        if not any(item.get("name") == "pipeline-alert" for item in labels):
            self.runner(
                [
                    "gh",
                    "label",
                    "create",
                    "pipeline-alert",
                    "--repo",
                    self.repo,
                    "--color",
                    "D93F0B",
                    "--description",
                    "Automated pipeline or upstream boundary alert",
                ],
                check=False,
                capture_output=True,
                text=True,
            )

        # shortcut: caps open pipeline-alert lookup at 100 issues; paginate via gh api if >100 open alerts ever accumulate
        list_res = self.runner(
            [
                "gh",
                "issue",
                "list",
                "--repo",
                self.repo,
                "--label",
                "pipeline-alert",
                "--state",
                "open",
                "--limit",
                "100",
                "--json",
                "number,url,body",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        marker = f"<!-- pipeline-alert-key: {alert_key} -->"
        for issue in json.loads(list_res.stdout or "[]"):
            if marker in (issue.get("body") or ""):
                stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
                comment_body = f"### Update ({stamp})\n\nThis failure occurred again.\n\n{body}"
                self.runner(
                    [
                        "gh",
                        "issue",
                        "comment",
                        str(issue["number"]),
                        "--repo",
                        self.repo,
                        "--body",
                        comment_body,
                    ],
                    check=True,
                    capture_output=True,
                    text=True,
                )
                return str(issue["url"])

        create_res = self.runner(
            [
                "gh",
                "issue",
                "create",
                "--repo",
                self.repo,
                "--label",
                "pipeline-alert",
                "--title",
                title,
                "--body",
                body,
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        return create_res.stdout.strip()
