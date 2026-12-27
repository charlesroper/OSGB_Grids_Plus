"""In-memory GitHub adapter test double."""

from __future__ import annotations

from pathlib import Path
from typing import Any


class FakeGitHubAdapter:
    def __init__(
        self,
        *,
        release_tags: list[str] | None = None,
        promote_result: dict[str, Any] | None = None,
        release_url: str = "https://github.com/owner/repo/releases/tag/2026.12.0",
        alert_url: str = "https://github.com/owner/repo/issues/99",
    ) -> None:
        self.release_tags = list(release_tags or [])
        self.promote_result = promote_result or {"status": "ok", "promoted": [], "skipped": []}
        self.release_url = release_url
        self.alert_url = alert_url
        self.calls: list[tuple[str, dict[str, Any]]] = []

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

    def promote_staging_assets(
        self,
        *,
        staging_tag: str | None = None,
        target_tag: str | None = None,
    ) -> dict[str, Any]:
        self.calls.append(
            (
                "promote_staging_assets",
                {"staging_tag": staging_tag, "target_tag": target_tag},
            )
        )
        return self.promote_result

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
