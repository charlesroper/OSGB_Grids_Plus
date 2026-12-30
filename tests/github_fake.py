"""In-memory GitHub adapter test double."""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from pathlib import Path
from typing import Any

from pipeline_common import RELEASE_TAG


class FakeGitHubAdapter:
    def __init__(
        self,
        *,
        release_tags: list[str] | None = None,
        release_url: str = "https://github.com/owner/repo/releases/tag/2026.12.0",
        alert_url: str = "https://github.com/owner/repo/issues/99",
        release_assets: dict[str, dict[str, dict[str, Any]]] | None = None,
        download_contents: dict[str, bytes] | None = None,
    ) -> None:
        self.release_tags = list(release_tags or [])
        self.release_url = release_url
        self.alert_url = alert_url
        self.release_assets = {
            tag: {name: dict(asset) for name, asset in assets.items()}
            for tag, assets in (release_assets or {}).items()
        }
        self.download_contents = dict(download_contents or {})
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def add_release_asset(
        self,
        release_tag: str,
        name: str,
        *,
        content: bytes = b"",
        digest: str | None = None,
    ) -> str:
        url = f"https://example.test/{release_tag}/{name}"
        self.release_assets.setdefault(release_tag, {})[name] = {
            "name": name,
            "digest": digest,
            "browser_download_url": url,
        }
        self.download_contents[url] = content
        return url

    def ensure_release(self, release_tag: str, *, prerelease: bool = False) -> None:
        self.calls.append(
            ("ensure_release", {"release_tag": release_tag, "prerelease": prerelease})
        )

    def list_release_tags(self) -> list[str]:
        self.calls.append(("list_release_tags", {}))
        return list(self.release_tags)

    def upload_release_assets(
        self,
        paths: list[Path],
        *,
        release_tag: str | None = None,
        large_asset_threshold: int | None = None,
        create_if_missing: bool = False,
        on_uploaded: Callable[[str], None] | None = None,
    ) -> None:
        self.calls.append(
            (
                "upload_release_assets",
                {
                    "paths": list(paths),
                    "release_tag": release_tag,
                    "large_asset_threshold": large_asset_threshold,
                    "create_if_missing": create_if_missing,
                },
            )
        )
        target_tag = release_tag or RELEASE_TAG
        for path in paths:
            content = path.read_bytes()
            digest = f"sha256:{hashlib.sha256(content).hexdigest()}"
            self.add_release_asset(target_tag, path.name, content=content, digest=digest)
            if on_uploaded is not None:
                on_uploaded(path.name)

    def list_release_assets(self, release_tag: str) -> list[dict[str, Any]] | None:
        self.calls.append(("list_release_assets", {"release_tag": release_tag}))
        assets = self.release_assets.get(release_tag)
        if assets is None:
            return None
        return [dict(asset) for asset in assets.values()]

    def download_release_asset(self, url: str, destination: Path) -> None:
        self.calls.append(("download_release_asset", {"url": url, "destination": destination}))
        destination.write_bytes(self.download_contents[url])

    def delete_release(self, release_tag: str) -> bool:
        self.calls.append(("delete_release", {"release_tag": release_tag}))
        return self.release_assets.pop(release_tag, None) is not None

    def delete_release_asset(self, release_tag: str, name: str) -> bool:
        self.calls.append(("delete_release_asset", {"release_tag": release_tag, "name": name}))
        assets = self.release_assets.get(release_tag)
        if not assets or name not in assets:
            return False
        asset = assets.pop(name)
        url = asset.get("browser_download_url")
        if isinstance(url, str):
            self.download_contents.pop(url, None)
        return True

    def publish_latest_release(
        self,
        *,
        tag: str,
        notes: str,
        assets: list[Path],
    ) -> str:
        self.calls.append(
            (
                "publish_latest_release",
                {"tag": tag, "notes": notes, "assets": list(assets)},
            )
        )
        return self.release_url

    def upsert_pipeline_alert(
        self,
        *,
        alert_key: str,
        title: str,
        body: str,
    ) -> str:
        self.calls.append(
            (
                "upsert_pipeline_alert",
                {"alert_key": alert_key, "title": title, "body": body},
            )
        )
        return self.alert_url
