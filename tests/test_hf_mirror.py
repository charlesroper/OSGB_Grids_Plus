"""Unit tests for Hugging Face CORS mirror rendering, staging, and sync."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml

import ci_helpers.hf_mirror as hf_mirror
from pipeline_common import GRID_LAYER_ORDER
from tests.ci_fixtures import make_manifest, make_snapshots


def _parse_hf_frontmatter(card_text: str) -> tuple[dict[str, Any], str]:
    assert card_text.startswith("---\n")
    _, fm_raw, body = card_text.split("---\n", 2)
    meta = yaml.safe_load(fm_raw)
    assert isinstance(meta, dict)
    return meta, body


def test_render_hf_dataset_card_frontmatter_configs_and_licences():
    manifest = make_manifest()
    manifest["crs"] = "EPSG:27700"
    manifest["outputs"]["bng_admin_bridge_vice_county"] = {"rows": 346955}
    manifest["outputs"]["bng_entities"] = {"rows": 1057}

    permissive_card = hf_mirror.render_hf_dataset_card(
        variant="permissive",
        tag="2026.12.2",
        repo="owner/repo",
        hf_repo="owner/osgb-grids-plus",
        manifest=manifest,
    )
    p_meta, p_body = _parse_hf_frontmatter(permissive_card)
    assert p_meta["license"] == ["cc-by-4.0", "other"]
    assert p_meta["license_name"] == "ogl-uk-3.0"
    assert (
        p_meta["license_link"]
        == "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
    )
    p_configs = {cfg["config_name"]: cfg for cfg in p_meta["configs"]}
    expected_permissive = {
        *GRID_LAYER_ORDER,
        "bng_admin_bridge",
        "bng_entities",
    }
    assert set(p_configs) == expected_permissive
    assert "bng_admin_bridge_vice_county" not in p_configs
    for name, cfg in p_configs.items():
        assert cfg["data_files"] == [{"split": "train", "path": f"{name}.parquet"}]
    assert sum(1 for cfg in p_configs.values() if cfg.get("default") is True) == 1
    assert (
        "https://huggingface.co/datasets/owner/osgb-grids-plus/resolve/main/bng_admin_bridge.parquet"
        in p_body
    )
    assert "2026.12.2" in p_body
    assert "320,000" in p_body
    assert "1,057" in p_body
    assert "bng_admin_bridge_vice_county.parquet" not in yaml.safe_dump(p_meta)

    vc_card = hf_mirror.render_hf_dataset_card(
        variant="vice_county",
        tag="2026.12.2",
        repo="owner/repo",
        hf_repo="owner/osgb-grids-plus-vice-county",
        manifest=manifest,
    )
    v_meta, v_body = _parse_hf_frontmatter(vc_card)
    assert v_meta["license"] == "gpl-3.0"
    assert v_meta["configs"] == [
        {
            "config_name": "bng_admin_bridge_vice_county",
            "default": True,
            "data_files": [{"split": "train", "path": "bng_admin_bridge_vice_county.parquet"}],
        }
    ]
    assert (
        "https://huggingface.co/datasets/owner/osgb-grids-plus-vice-county/resolve/main/bng_admin_bridge_vice_county.parquet"
        in v_body
    )
    assert "346,955" in v_body
    assert "2026.12.2" in v_body
    assert "GPL-3.0-only" in v_body


def test_render_hf_dataset_cards_derive_catalogue_text():
    manifest = make_manifest()
    manifest["crs"] = "EPSG:27700"
    permissive_card = hf_mirror.render_hf_dataset_card(
        variant="permissive", tag="2026.12.2", repo="owner/repo", manifest=manifest
    )
    p_meta, p_body = _parse_hf_frontmatter(permissive_card)
    assert p_meta["license"] == ["cc-by-4.0", "other"]
    assert p_meta["license_name"] == "ogl-uk-3.0"
    assert "Includes all **Grid Tile** layers (`100km` to `1km`)" in p_body
    assert "desktop GeoPackages `osgb_grids.gpkg` and `osgb_vice_counties.gpkg`" in p_body
    assert "- Upstream boundary data: `OGL-UK-3.0` (`LICENSES/OGL-UK-3.0.txt`)." in p_body
    assert "- `GPL-3.0-only` Watsonian vice-county rows" in p_body

    vice_county_card = hf_mirror.render_hf_dataset_card(
        variant="vice_county", tag="2026.12.2", repo="owner/repo", manifest=manifest
    )
    v_meta, v_body = _parse_hf_frontmatter(vice_county_card)
    assert v_meta["license"] == "gpl-3.0"
    assert (
        "- Upstream vice-county boundaries (Biological Records Centre): "
        "`GPL-3.0-only` (`LICENSES/GPL-3.0-only.txt`)."
    ) in v_body
    assert (
        "- Permissive **Grid Tile** layers and `OGL-UK-3.0` Domains are published separately"
        in v_body
    )


def test_render_hf_dataset_card_uses_catalogue_sentinels(monkeypatch):
    monkeypatch.setattr(
        hf_mirror,
        "GRID_RESOLUTIONS",
        (SimpleNamespace(label="alpha"), SimpleNamespace(label="gamma")),
    )
    monkeypatch.setattr(
        hf_mirror,
        "RELEASE_ASSETS",
        (
            SimpleNamespace(filename="one.gpkg", fmt="gpkg", mirror_target="github_only"),
            SimpleNamespace(filename="two.gpkg", fmt="gpkg", mirror_target="github_only"),
        ),
    )
    monkeypatch.setattr(
        hf_mirror,
        "hf_mirror_licences",
        lambda variant: (
            ("CC-BY-4.0.txt", "Upstream.txt") if variant == "permissive" else ("Vice-only.txt",)
        ),
    )
    monkeypatch.setattr(hf_mirror, "LICENCE_DEFS", {"Upstream": {"path": "https://up.example"}})
    card = hf_mirror.render_hf_dataset_card(
        variant="permissive", tag="2026.12.2", repo="owner/repo", manifest=make_manifest()
    )
    assert "Includes all **Grid Tile** layers (`alpha` to `gamma`)" in card
    assert "desktop GeoPackages `one.gpkg` and `two.gpkg`" in card
    assert "- Upstream boundary data: `Upstream` (`LICENSES/Upstream.txt`)." in card
    assert "license_name: upstream" in card
    assert 'license_link: "https://up.example"' in card


def _make_hf_fixture_tree(tmp_path: Path) -> dict[str, Any]:
    dist_dir = tmp_path / "dist"
    dist_dir.mkdir(parents=True)
    for layer in GRID_LAYER_ORDER:
        (dist_dir / f"{layer}.parquet").write_bytes(f"grid:{layer}".encode())
    (dist_dir / "bng_admin_bridge.parquet").write_bytes(b"bridge-permissive")
    (dist_dir / "bng_admin_bridge_vice_county.parquet").write_bytes(b"bridge-vice-county")
    (dist_dir / "bng_entities.parquet").write_bytes(b"entities")
    (dist_dir / "osgb_grids.gpkg").write_bytes(b"huge-gpkg")
    (dist_dir / "osgb_vice_counties.gpkg").write_bytes(b"vc-gpkg")
    sums_path = dist_dir / "SHA256SUMS"
    sums_path.write_text("deadbeef  bng_admin_bridge.parquet\n")

    manifest = make_manifest()
    manifest["crs"] = "EPSG:27700"
    manifest["outputs"]["bng_admin_bridge_vice_county"] = {"rows": 346955}
    manifest["outputs"]["bng_entities"] = {"rows": 1057}
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest))

    snapshots_path = tmp_path / "enrichment_snapshots.json"
    snapshots_path.write_text(json.dumps(make_snapshots()) + "\n")

    datapackage_path = tmp_path / "datapackage.json"
    datapackage_path.write_text('{"name": "osgb-grids-plus"}\n')

    notice_path = tmp_path / "NOTICE"
    notice_path.write_text("NOTICE text\n")

    licences_dir = tmp_path / "LICENSES"
    licences_dir.mkdir()
    (licences_dir / "CC-BY-4.0.txt").write_text("CC-BY-4.0")
    (licences_dir / "OGL-UK-3.0.txt").write_text("OGL-UK-3.0")
    (licences_dir / "GPL-3.0-only.txt").write_text("GPL-3.0-only")

    return {
        "dist_dir": dist_dir,
        "manifest_path": manifest_path,
        "snapshots_path": snapshots_path,
        "datapackage_path": datapackage_path,
        "sha256sums_path": sums_path,
        "notice_path": notice_path,
        "licences_dir": licences_dir,
    }


def test_stage_hf_repo_separates_permissive_and_vice_county_strictly(tmp_path: Path):
    fx = _make_hf_fixture_tree(tmp_path)
    p_dir = tmp_path / "stage_permissive"
    v_dir = tmp_path / "stage_vice_county"

    hf_mirror.stage_hf_repo(variant="permissive", tag="2026.12.2", stage_dir=p_dir, **fx)
    p_files = {p.relative_to(p_dir).as_posix() for p in p_dir.rglob("*") if p.is_file()}
    expected_permissive = {
        *(f"{layer}.parquet" for layer in GRID_LAYER_ORDER),
        "bng_admin_bridge.parquet",
        "bng_entities.parquet",
        "manifest.json",
        "enrichment_snapshots.json",
        "datapackage.json",
        "SHA256SUMS",
        "NOTICE",
        "LICENSES/CC-BY-4.0.txt",
        "LICENSES/OGL-UK-3.0.txt",
        "README.md",
    }
    assert p_files == expected_permissive
    assert not any("vice_county" in rel for rel in p_files)
    assert "osgb_grids.gpkg" not in p_files
    assert "osgb_vice_counties.gpkg" not in p_files
    assert "LICENSES/GPL-3.0-only.txt" not in p_files
    assert (p_dir / "bng_admin_bridge.parquet").read_bytes() == b"bridge-permissive"

    hf_mirror.stage_hf_repo(variant="vice_county", tag="2026.12.2", stage_dir=v_dir, **fx)
    v_files = {p.relative_to(v_dir).as_posix() for p in v_dir.rglob("*") if p.is_file()}
    expected_vc = {
        "bng_admin_bridge_vice_county.parquet",
        "manifest.json",
        "enrichment_snapshots.json",
        "SHA256SUMS",
        "NOTICE",
        "LICENSES/GPL-3.0-only.txt",
        "README.md",
    }
    assert v_files == expected_vc
    assert "osgb_grids.gpkg" not in v_files
    assert "osgb_vice_counties.gpkg" not in v_files
    assert "datapackage.json" not in v_files
    assert "bng_admin_bridge.parquet" not in v_files
    assert (v_dir / "bng_admin_bridge_vice_county.parquet").read_bytes() == b"bridge-vice-county"

    (fx["dist_dir"] / "bng_admin_bridge.parquet").unlink()
    with pytest.raises(FileNotFoundError, match="bng_admin_bridge.parquet"):
        hf_mirror.stage_hf_repo(
            variant="permissive", tag="2026.12.2", stage_dir=tmp_path / "missing", **fx
        )


class _FakeHfApi:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.uploaded_files: dict[str, set[str]] = {}

    def create_repo(self, repo_id: str, *, repo_type: str | None = None, exist_ok: bool = False):
        self.calls.append(
            ("create_repo", {"repo_id": repo_id, "repo_type": repo_type, "exist_ok": exist_ok})
        )

    def upload_folder(
        self,
        *,
        repo_id: str,
        folder_path: str | Path,
        commit_message: str | None = None,
        repo_type: str | None = None,
    ):
        root = Path(folder_path)
        self.uploaded_files[repo_id] = {
            p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()
        }
        self.calls.append(
            (
                "upload_folder",
                {
                    "repo_id": repo_id,
                    "commit_message": commit_message,
                    "repo_type": repo_type,
                },
            )
        )
        return SimpleNamespace(oid=f"oid-{repo_id}")

    def create_tag(
        self,
        repo_id: str,
        *,
        tag: str,
        tag_message: str | None = None,
        revision: str | None = None,
        repo_type: str | None = None,
        exist_ok: bool = False,
    ):
        self.calls.append(
            (
                "create_tag",
                {
                    "repo_id": repo_id,
                    "tag": tag,
                    "tag_message": tag_message,
                    "revision": revision,
                    "repo_type": repo_type,
                    "exist_ok": exist_ok,
                },
            )
        )


def test_sync_huggingface_mirror(tmp_path: Path):
    fx = _make_hf_fixture_tree(tmp_path)
    fake_api = _FakeHfApi()

    result = hf_mirror.sync_huggingface_mirror(
        tag="2026.12.2",
        hf_repo="owner/osgb-grids-plus",
        hf_vice_county_repo="owner/osgb-grids-plus-vice-county",
        repo="owner/repo",
        api=fake_api,
        **fx,
    )
    assert result["status"] == "synced"
    assert result["tag"] == "2026.12.2"
    assert set(result["repos"]) == {
        "owner/osgb-grids-plus",
        "owner/osgb-grids-plus-vice-county",
    }

    assert fake_api.calls == [
        (
            "create_repo",
            {"repo_id": "owner/osgb-grids-plus", "repo_type": "dataset", "exist_ok": True},
        ),
        (
            "upload_folder",
            {
                "repo_id": "owner/osgb-grids-plus",
                "commit_message": "chore(release): sync 2026.12.2",
                "repo_type": "dataset",
            },
        ),
        (
            "create_tag",
            {
                "repo_id": "owner/osgb-grids-plus",
                "tag": "2026.12.2",
                "tag_message": "Mirror of GitHub Release 2026.12.2",
                "revision": "oid-owner/osgb-grids-plus",
                "repo_type": "dataset",
                "exist_ok": True,
            },
        ),
        (
            "create_repo",
            {
                "repo_id": "owner/osgb-grids-plus-vice-county",
                "repo_type": "dataset",
                "exist_ok": True,
            },
        ),
        (
            "upload_folder",
            {
                "repo_id": "owner/osgb-grids-plus-vice-county",
                "commit_message": "chore(release): sync 2026.12.2",
                "repo_type": "dataset",
            },
        ),
        (
            "create_tag",
            {
                "repo_id": "owner/osgb-grids-plus-vice-county",
                "tag": "2026.12.2",
                "tag_message": "Mirror of GitHub Release 2026.12.2",
                "revision": "oid-owner/osgb-grids-plus-vice-county",
                "repo_type": "dataset",
                "exist_ok": True,
            },
        ),
    ]
    assert (
        "bng_admin_bridge_vice_county.parquet"
        not in fake_api.uploaded_files["owner/osgb-grids-plus"]
    )
    assert (
        "bng_admin_bridge_vice_county.parquet"
        in fake_api.uploaded_files["owner/osgb-grids-plus-vice-county"]
    )
    assert "osgb_grids.gpkg" not in fake_api.uploaded_files["owner/osgb-grids-plus"]
    assert "osgb_grids.gpkg" not in fake_api.uploaded_files["owner/osgb-grids-plus-vice-county"]
    assert "osgb_vice_counties.gpkg" not in fake_api.uploaded_files["owner/osgb-grids-plus"]
    assert (
        "osgb_vice_counties.gpkg"
        not in fake_api.uploaded_files["owner/osgb-grids-plus-vice-county"]
    )

    # Staging validates both repos before any API mutation occurs.
    partial_fx = _make_hf_fixture_tree(tmp_path / "partial")
    (partial_fx["dist_dir"] / "bng_admin_bridge_vice_county.parquet").unlink()
    untouched_api = _FakeHfApi()
    with pytest.raises(FileNotFoundError, match="bng_admin_bridge_vice_county.parquet"):
        hf_mirror.sync_huggingface_mirror(
            tag="2026.12.2",
            hf_repo="owner/osgb-grids-plus",
            hf_vice_county_repo="owner/osgb-grids-plus-vice-county",
            repo="owner/repo",
            api=untouched_api,
            **partial_fx,
        )
    assert untouched_api.calls == []
