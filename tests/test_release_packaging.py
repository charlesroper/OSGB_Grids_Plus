"""Unit tests for release metadata packaging and CalVer release orchestration."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

import ci_helpers.release_packaging as release_packaging
from pipeline_common import GRID_LAYER_ORDER, sha256_file
from tests.ci_fixtures import (
    forbid_side_effects,
    make_manifest,
    make_snapshots,
    setup_release_fixture,
)
from tests.github_fake import FakeGitHubAdapter


def test_compute_next_calver_increments_same_month_micro():
    dec_16 = datetime(2026, 12, 16, 10, 0, tzinfo=timezone.utc)
    assert release_packaging.compute_next_calver([], now=dec_16) == "2026.12.0"
    assert (
        release_packaging.compute_next_calver(["boundaries-cache", "2026.11.3"], now=dec_16)
        == "2026.12.0"
    )
    assert release_packaging.compute_next_calver(["2026.12.0"], now=dec_16) == "2026.12.1"
    assert (
        release_packaging.compute_next_calver(
            ["2026.12.0", "2026.12.9", "2026.12.10", "v2026.12.99"], now=dec_16
        )
        == "2026.12.11"
    )


def test_publish_calver_release_uploads_split_bridge_and_entities_assets(
    tmp_path: Path, monkeypatch
):
    dist_dir = tmp_path / "dist"
    dist_dir.mkdir()
    for layer in GRID_LAYER_ORDER:
        (dist_dir / f"{layer}.parquet").write_bytes(b"g")
    for extra in (
        "bng_admin_bridge.parquet",
        "bng_admin_bridge_vice_county.parquet",
        "bng_entities.parquet",
        "osgb_grids.gpkg",
        "osgb_vice_counties.gpkg",
    ):
        (dist_dir / extra).write_bytes(b"x")
    manifest = make_manifest()
    manifest["outputs"]["bng_admin_bridge_vice_county"] = {"rows": 346955}
    manifest["outputs"]["bng_entities"] = {"rows": 1057}
    manifest["outputs"]["osgb_vice_counties_gpkg"] = {"boundary_rows": 111, "bridge_rows": 346955}
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest))
    snapshots_path = tmp_path / "enrichment_snapshots.json"
    snapshots_path.write_text(json.dumps(make_snapshots()) + "\n")
    datapackage_path = tmp_path / "datapackage.json"
    sha256sums_path = dist_dir / "SHA256SUMS"

    fake = FakeGitHubAdapter(release_url="https://github.com/owner/repo/releases/tag/2026.12.2")

    url = release_packaging.publish_calver_release(
        tag="2026.12.2",
        repo="owner/repo",
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        datapackage_path=datapackage_path,
        sha256sums_path=sha256sums_path,
        adapter=fake,
    )
    assert url == "https://github.com/owner/repo/releases/tag/2026.12.2"
    publish_calls = [kwargs for name, kwargs in fake.calls if name == "publish_latest_release"]
    assert len(publish_calls) == 1
    assert publish_calls[0]["tag"] == "2026.12.2"
    expected_assets = {
        *(f"{layer}.parquet" for layer in GRID_LAYER_ORDER),
        "bng_admin_bridge.parquet",
        "bng_admin_bridge_vice_county.parquet",
        "bng_entities.parquet",
        "osgb_grids.gpkg",
        "osgb_vice_counties.gpkg",
        "manifest.json",
        "enrichment_snapshots.json",
        "datapackage.json",
        "SHA256SUMS",
    }
    assert {path.name for path in publish_calls[0]["assets"]} == expected_assets

    assert datapackage_path.exists()
    dp = json.loads(datapackage_path.read_text())
    assert dp["$schema"] == "https://datapackage.org/profiles/2.0/datapackage.json"
    dp_by_name = {r["name"]: r for r in dp["resources"]}
    assert "bng_grid_100km" in dp_by_name
    assert "bng_admin_bridge_vice_county" in dp_by_name
    assert "bng_entities" in dp_by_name
    assert "osgb_grids_gpkg" in dp_by_name
    assert "osgb_vice_counties_gpkg" in dp_by_name
    assert dp_by_name["bng_admin_bridge_vice_county"]["licenses"][0]["name"] == "GPL-3.0-only"
    assert dp_by_name["osgb_vice_counties_gpkg"]["licenses"][0]["name"] == "GPL-3.0-only"
    assert (
        dp_by_name["bng_admin_bridge"]["bytes"]
        == (dist_dir / "bng_admin_bridge.parquet").stat().st_size
    )
    assert dp_by_name["bng_admin_bridge"]["hash"].startswith("sha256:")
    assert dp_by_name["bng_admin_bridge"]["path"].startswith(
        "https://github.com/owner/repo/releases/latest/download/"
    )
    assert {s["path"] for s in dp["sources"]} >= {
        "https://example.test/country",
        "https://example.test/parks",
        "https://example.test/england_aonb",
        "https://example.test/wales_aonb",
        "https://example.test/scotland_nsa",
    }
    assert {f["name"] for f in dp_by_name["bng_grid_100km"]["schema"]["fields"]} == {
        "bng_ref",
        "tile_100km",
        "tile_10km",
        "england",
        "wales",
        "scotland",
        "geometry",
    }

    assert sha256sums_path.exists()
    sums_lines = [line for line in sha256sums_path.read_text().splitlines() if line.strip()]
    sums_map = {name: digest for line in sums_lines for digest, name in [line.split("  ", 1)]}
    assert set(sums_map) == (expected_assets - {"SHA256SUMS"})
    for fname, digest in sums_map.items():
        path = (
            manifest_path
            if fname == "manifest.json"
            else snapshots_path
            if fname == "enrichment_snapshots.json"
            else datapackage_path
            if fname == "datapackage.json"
            else dist_dir / fname
        )
        assert digest == sha256_file(path)

    notes = publish_calls[0]["notes"]
    assert "Eryri" in notes
    assert "Snowdonia" not in notes
    for asset_name in expected_assets:
        assert f"`{asset_name}`" in notes
        assert f"https://github.com/owner/repo/releases/download/2026.12.2/{asset_name}" in notes
    assert "320,000" in notes
    assert "346,955" in notes
    assert "1,057" in notes
    assert sums_map["bng_admin_bridge.parquet"] in notes
    assert sums_map["datapackage.json"] in notes
    assert sha256_file(sha256sums_path) in notes
    assert "MIT" in notes
    assert "CC-BY-4.0" in notes
    assert "OGL-UK-3.0" in notes
    assert "GPL-3.0-only" in notes
    assert (
        "For pipeline, code, and documentation changes, see "
        "[`CHANGELOG.md`](https://github.com/owner/repo/blob/main/CHANGELOG.md)."
    ) in notes


def test_generate_datapackage_derives_version_from_manifest_build_timestamp(tmp_path: Path):
    dist_dir, manifest_path, snapshots_path, dp_path, _ = setup_release_fixture(tmp_path)
    manifest = json.loads(manifest_path.read_text())
    manifest["built_at"] = "1999-11-30T23:45:00+00:00"
    manifest_path.write_text(json.dumps(manifest))

    package = release_packaging.generate_datapackage(
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        out_path=dp_path,
    )
    assert package["version"] == "1999.11"
    assert json.loads(dp_path.read_text())["version"] == "1999.11"

    overridden = release_packaging.generate_datapackage(
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        out_path=dp_path,
        version="2026.12",
    )
    assert overridden["version"] == "2026.12"


def test_render_release_notes_derives_licences_and_vice_county_assets_from_catalogue(
    tmp_path: Path, monkeypatch
):
    asset = tmp_path / "bng_grid_100km.parquet"
    asset.write_bytes(b"g")
    notes = release_packaging.render_release_notes(
        tag="2026.12.2",
        assets=[asset],
        manifest=make_manifest(),
        repo="owner/repo",
    )
    assert (
        "- **Compiled and derived datasets:** `CC-BY-4.0` "
        "(Creative Commons Attribution 4.0 International; `LICENSES/CC-BY-4.0.txt`)."
    ) in notes
    assert (
        "- **Upstream boundary data:** `OGL-UK-3.0` (Open Government Licence v3.0) "
        "for Crown, ONS, and devolved sources "
        "(`bng_admin_bridge.parquet` and `osgb_grids.gpkg`, **Grid Tile** layers); "
        "`GPL-3.0-only` (GNU General Public License v3.0 only) exclusively for the standalone "
        "`bng_admin_bridge_vice_county.parquet` and `osgb_vice_counties.gpkg` assets."
    ) in notes

    monkeypatch.setattr(
        release_packaging,
        "RELEASE_ASSETS",
        (
            SimpleNamespace(
                key="sentinel_grid", filename="sentinel_grid.parquet", licences=("Data", "Upstream")
            ),
            SimpleNamespace(
                key="sentinel_file", filename="sentinel_file.gpkg", licences=("Data", "Upstream")
            ),
            SimpleNamespace(
                key="sentinel_vice", filename="sentinel_vice.parquet", licences=("Vice",)
            ),
        ),
    )
    monkeypatch.setattr(
        release_packaging,
        "LICENCE_DEFS",
        {
            "Data": {"title": "Data Title"},
            "Upstream": {"title": "Upstream Title"},
            "Vice": {"title": "Vice Title"},
        },
    )
    monkeypatch.setattr(release_packaging, "DEFAULT_DATA_LICENCE", "Data")
    monkeypatch.setattr(release_packaging, "VICE_COUNTY_LICENCE", "Vice")
    monkeypatch.setattr(release_packaging, "GRID_LAYER_ORDER", ("sentinel_grid",))
    derived = release_packaging.render_release_notes(
        tag="2026.12.2",
        assets=[asset],
        manifest=make_manifest(),
        repo="owner/repo",
    )
    assert (
        "- **Compiled and derived datasets:** `Data` (Data Title; `LICENSES/Data.txt`)."
    ) in derived
    assert (
        "`Upstream` (Upstream Title) for Crown, ONS, and devolved sources "
        "(`sentinel_file.gpkg`, **Grid Tile** layers); `Vice` (Vice Title) "
        "exclusively for the standalone `sentinel_vice.parquet` assets."
    ) in derived


def test_render_release_notes_includes_data_diff_for_changed_and_unchanged(tmp_path: Path):
    asset = tmp_path / "bng_grid_100km.parquet"
    asset.write_bytes(b"g")
    old_m = make_manifest(boundary_sha="11111111aaaa", tile_100_rows=60)
    old_s = make_snapshots(park_entities=15, park_sha="aaaa00001111")

    unchanged = release_packaging.render_release_notes(
        tag="2026.12.2",
        assets=[asset],
        manifest=old_m,
        snapshots=old_s,
        prev_manifest=old_m,
        prev_snapshots=old_s,
        repo="owner/repo",
    )
    assert "### What changed in the data" in unchanged
    assert "No **Boundary Snapshot** or boundary cache SHA-256 hashes changed" in unchanged
    assert "CHANGELOG.md" in unchanged

    new_m = make_manifest(boundary_sha="11111111aaaa", tile_100_rows=61)
    new_s = make_snapshots(park_entities=16, park_sha="bbbb99998888")
    changed = release_packaging.render_release_notes(
        tag="2026.12.3",
        assets=[asset],
        manifest=new_m,
        snapshots=new_s,
        prev_manifest=old_m,
        prev_snapshots=old_s,
        repo="owner/repo",
    )
    assert "### What changed in the data" in changed
    assert "One or more **Boundary Snapshot** or boundary cache SHA-256 hashes changed" in changed
    assert "15 -> 16" in changed
    assert "60 -> 61" in changed
    assert "CHANGELOG.md" in changed


def test_publish_calver_release_dry_run_returns_notes_without_side_effects(
    tmp_path: Path, monkeypatch
):
    dist_dir, manifest_path, snapshots_path, dp_path, sums_path = setup_release_fixture(tmp_path)
    prev_m = tmp_path / "prev_manifest.json"
    prev_s = tmp_path / "prev_snapshots.json"
    prev_m.write_text(json.dumps(make_manifest(tile_100_rows=60)))
    prev_s.write_text(json.dumps(make_snapshots(park_entities=15, park_sha="aaaa00001111")))

    dp_before = dp_path.read_bytes()
    sums_before = sums_path.read_bytes()

    fake = FakeGitHubAdapter(release_url="https://github.com/owner/repo/releases/tag/2026.12.5")
    real_url = release_packaging.publish_calver_release(
        tag="2026.12.5",
        repo="owner/repo",
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        datapackage_path=dp_path,
        sha256sums_path=sums_path,
        prev_manifest_path=prev_m,
        prev_snapshots_path=prev_s,
        adapter=fake,
    )
    assert real_url == "https://github.com/owner/repo/releases/tag/2026.12.5"
    publish_calls = [kwargs for name, kwargs in fake.calls if name == "publish_latest_release"]
    assert len(publish_calls) == 1
    captured_notes = [publish_calls[0]["notes"]]

    forbid_side_effects(monkeypatch)
    dry_run_fake = FakeGitHubAdapter()

    preview = release_packaging.publish_calver_release(
        tag="2026.12.5",
        repo="owner/repo",
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        datapackage_path=dp_path,
        sha256sums_path=sums_path,
        prev_manifest_path=prev_m,
        prev_snapshots_path=prev_s,
        dry_run=True,
        adapter=dry_run_fake,
    )
    assert preview == captured_notes[0]
    assert "### What changed in the data" in preview
    assert "15 -> 16" in preview
    assert "60 -> 61" in preview
    assert dp_path.read_bytes() == dp_before
    assert sums_path.read_bytes() == sums_before
    assert dry_run_fake.calls == []


@pytest.mark.parametrize("missing_kind", ["core", "datapackage", "sha256sums"])
def test_publish_calver_release_dry_run_fails_on_missing_inputs(
    tmp_path: Path, monkeypatch, missing_kind: str
):
    dist_dir, manifest_path, snapshots_path, dp_path, sums_path = setup_release_fixture(tmp_path)
    target = {
        "core": dist_dir / "bng_grid_100km.parquet",
        "datapackage": dp_path,
        "sha256sums": sums_path,
    }[missing_kind]
    target.unlink()
    forbid_side_effects(monkeypatch)

    with pytest.raises(FileNotFoundError):
        release_packaging.publish_calver_release(
            tag="2026.12.5",
            repo="owner/repo",
            dist_dir=dist_dir,
            manifest_path=manifest_path,
            snapshots_path=snapshots_path,
            datapackage_path=dp_path,
            sha256sums_path=sums_path,
            dry_run=True,
        )
    assert not target.exists()
