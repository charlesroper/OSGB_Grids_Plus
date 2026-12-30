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
    setup_drift_fixture,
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
    uploaded = {path.name: path for path in publish_calls[0]["assets"]}
    assert sha256_file(uploaded["datapackage.json"]) in notes
    assert sha256_file(uploaded["SHA256SUMS"]) in notes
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


def _parse_sums(path: Path) -> dict[str, str]:
    return {
        name: digest
        for line in path.read_text().splitlines()
        if line.strip()
        for digest, name in [line.split("  ", 1)]
    }


def test_generate_metadata_pinned_base_url_preserves_latest_root_and_shares_core(tmp_path: Path):
    dist_dir, manifest_path, snapshots_path, root_dp_path, root_sums_path = setup_release_fixture(
        tmp_path
    )
    root_dp_bytes = root_dp_path.read_bytes()
    root_package = json.loads(root_dp_bytes)
    release_dir = tmp_path / "release"
    release_dp_path = release_dir / "datapackage.json"
    release_sums_path = release_dir / "SHA256SUMS"
    pinned_base = "https://github.com/owner/repo/releases/download/2026.12.5"

    all_assets, sums_out = release_packaging.generate_metadata(
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        datapackage_path=release_dp_path,
        sha256sums_path=release_sums_path,
        repo="owner/repo",
        base_url=pinned_base,
    )

    assert sums_out == release_sums_path
    assert release_dp_path in all_assets
    assert release_sums_path in all_assets
    assert root_dp_path.read_bytes() == root_dp_bytes
    assert _parse_sums(root_sums_path)["datapackage.json"] == sha256_file(root_dp_path)

    release_package = json.loads(release_dp_path.read_text())
    for key in root_package:
        if key != "resources":
            assert release_package[key] == root_package[key]
    root_resources = {r["name"]: r for r in root_package["resources"]}
    release_resources = {r["name"]: r for r in release_package["resources"]}
    assert set(release_resources) == set(root_resources)
    for name, root_res in root_resources.items():
        release_res = release_resources[name]
        assert release_res["path"] == f"{pinned_base}/{root_res['path'].rsplit('/', 1)[-1]}"
        assert root_res["path"].startswith(
            "https://github.com/owner/repo/releases/latest/download/"
        )
        assert {k: v for k, v in release_res.items() if k != "path"} == {
            k: v for k, v in root_res.items() if k != "path"
        }

    release_sums = _parse_sums(release_sums_path)
    core_names = {root_res["path"].rsplit("/", 1)[-1] for root_res in root_resources.values()}
    assert set(release_sums) == core_names | {"datapackage.json"}
    assert release_sums["datapackage.json"] == sha256_file(release_dp_path)
    assert release_sums["datapackage.json"] != sha256_file(root_dp_path)
    asset_paths = {
        "manifest.json": manifest_path,
        "enrichment_snapshots.json": snapshots_path,
    }
    for name, digest in release_sums.items():
        if name == "datapackage.json":
            continue
        path = asset_paths.get(name, dist_dir / name)
        assert digest == sha256_file(path)


def test_release_metadata_tamper_rejected_by_verification(tmp_path: Path):
    import shutil

    import verify_pipeline
    from pipeline_common import WorkspacePaths, core_release_assets

    dist_dir, manifest_path, snapshots_path, _, _ = setup_release_fixture(tmp_path)
    release_dir = tmp_path / "release"
    release_dp_path = release_dir / "datapackage.json"
    release_sums_path = release_dir / "SHA256SUMS"
    release_packaging.generate_metadata(
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        datapackage_path=release_dp_path,
        sha256sums_path=release_sums_path,
        repo="owner/repo",
        base_url="https://github.com/owner/repo/releases/download/2026.12.5",
    )

    workspace_root = tmp_path / "workspace"
    (workspace_root / "dist").mkdir(parents=True)
    for asset in core_release_assets(dist_dir, manifest_path, snapshots_path):
        relative = Path("dist") / asset.name if asset.parent == dist_dir else Path(asset.name)
        shutil.copyfile(asset, workspace_root / relative)
    shutil.copyfile(release_dp_path, workspace_root / "datapackage.json")
    shutil.copyfile(release_sums_path, workspace_root / "dist" / "SHA256SUMS")
    workspace = WorkspacePaths(workspace_root)

    verify_pipeline.check_datapackage(workspace=workspace)
    verify_pipeline.check_sha256sums(workspace=workspace)

    release_dp_path.write_text(release_dp_path.read_text() + " ")
    shutil.copyfile(release_dp_path, workspace_root / "datapackage.json")
    with pytest.raises(AssertionError, match="SHA-256 mismatch"):
        verify_pipeline.check_sha256sums(workspace=workspace)


def test_publish_calver_release_attaches_pinned_datapackage_and_matching_checksums(tmp_path: Path):
    from pipeline_common import core_release_assets

    dist_dir, manifest_path, snapshots_path, root_dp_path, root_sums_path = setup_release_fixture(
        tmp_path
    )
    root_dp_bytes = root_dp_path.read_bytes()
    root_sums_bytes = root_sums_path.read_bytes()
    root_package = json.loads(root_dp_bytes)
    fake = FakeGitHubAdapter(release_url="https://github.com/owner/repo/releases/tag/2026.12.2")

    release_packaging.publish_calver_release(
        tag="2026.12.2",
        repo="owner/repo",
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        datapackage_path=root_dp_path,
        sha256sums_path=root_sums_path,
        adapter=fake,
    )

    publish_calls = [kwargs for name, kwargs in fake.calls if name == "publish_latest_release"]
    assert len(publish_calls) == 1
    uploaded = {path.name: path for path in publish_calls[0]["assets"]}
    assert "datapackage.json" in uploaded
    assert "SHA256SUMS" in uploaded
    assert root_dp_path.read_bytes() == root_dp_bytes
    assert root_sums_path.read_bytes() == root_sums_bytes

    release_dp_path = uploaded["datapackage.json"]
    release_sums_path = uploaded["SHA256SUMS"]
    assert release_dp_path != root_dp_path
    assert release_sums_path != root_sums_path
    assert release_dp_path.exists() and release_sums_path.exists()

    pinned_base = "https://github.com/owner/repo/releases/download/2026.12.2/"
    latest_base = "https://github.com/owner/repo/releases/latest/download/"
    release_package = json.loads(release_dp_path.read_text())
    root_resources = {r["name"]: r for r in root_package["resources"]}
    release_resources = {r["name"]: r for r in release_package["resources"]}
    assert set(release_resources) == set(root_resources)
    for name, root_res in root_resources.items():
        release_res = release_resources[name]
        assert root_res["path"].startswith(latest_base)
        assert release_res["path"].startswith(pinned_base)
        assert {k: v for k, v in release_res.items() if k != "path"} == {
            k: v for k, v in root_res.items() if k != "path"
        }

    release_sums = _parse_sums(release_sums_path)
    core_assets = core_release_assets(dist_dir, manifest_path, snapshots_path)
    assert set(release_sums) == {path.name for path in core_assets} | {"datapackage.json"}
    assert "SHA256SUMS" not in release_sums
    assert release_sums["datapackage.json"] == sha256_file(release_dp_path)
    assert release_sums["datapackage.json"] != sha256_file(root_dp_path)
    for asset in core_assets:
        assert release_sums[asset.name] == sha256_file(asset)

    notes = publish_calls[0]["notes"]
    assert sha256_file(release_dp_path) in notes
    assert sha256_file(release_sums_path) in notes
    assert f"{pinned_base}datapackage.json" in notes


def test_publish_calver_release_dry_run_creates_no_metadata_files(tmp_path: Path, monkeypatch):
    dist_dir, manifest_path, snapshots_path, dp_path, sums_path = setup_release_fixture(tmp_path)
    before = {
        path.relative_to(tmp_path): path.read_bytes()
        for path in tmp_path.rglob("*")
        if path.is_file()
    }
    forbid_side_effects(monkeypatch)

    preview = release_packaging.publish_calver_release(
        tag="2026.12.2",
        repo="owner/repo",
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        datapackage_path=dp_path,
        sha256sums_path=sums_path,
        dry_run=True,
    )

    after = {
        path.relative_to(tmp_path): path.read_bytes()
        for path in tmp_path.rglob("*")
        if path.is_file()
    }
    assert before == after
    assert not (dist_dir / "release").exists()
    assert "https://github.com/owner/repo/releases/download/2026.12.2/datapackage.json" in preview


def test_check_release_drift_passes_then_reports_manifest_mismatch(tmp_path: Path):
    dist_dir, manifest_path, snapshots_path, committed_manifest, committed_dp = setup_drift_fixture(
        tmp_path
    )
    datapackage_path = tmp_path / "datapackage.json"
    release_packaging.check_release_drift(
        committed_manifest_path=committed_manifest,
        committed_datapackage_path=committed_dp,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        dist_dir=dist_dir,
        datapackage_path=datapackage_path,
    )

    manifest = json.loads(manifest_path.read_text())
    committed_built_at = manifest["built_at"]
    manifest["built_at"] = "2026-12-17T00:00:00+00:00"
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")

    with pytest.raises(RuntimeError, match="manifest.json") as exc_info:
        release_packaging.check_release_drift(
            committed_manifest_path=committed_manifest,
            committed_datapackage_path=committed_dp,
            manifest_path=manifest_path,
            snapshots_path=snapshots_path,
            dist_dir=dist_dir,
            datapackage_path=datapackage_path,
        )
    message = str(exc_info.value)
    assert "built_at" in message
    assert committed_built_at in message
    assert "2026-12-17T00:00:00+00:00" in message


def test_check_release_drift_rejects_core_asset_hash_mismatch_with_digests(tmp_path: Path):
    dist_dir, manifest_path, snapshots_path, committed_manifest, committed_dp = setup_drift_fixture(
        tmp_path
    )
    asset = dist_dir / "bng_grid_100km.parquet"
    expected_digest = sha256_file(asset)
    asset.write_bytes(b"tampered-grid")
    actual_digest = sha256_file(asset)

    with pytest.raises(RuntimeError, match=f"core asset {asset.name}") as exc_info:
        release_packaging.check_release_drift(
            committed_manifest_path=committed_manifest,
            committed_datapackage_path=committed_dp,
            manifest_path=manifest_path,
            snapshots_path=snapshots_path,
            dist_dir=dist_dir,
            datapackage_path=tmp_path / "datapackage.json",
        )
    message = str(exc_info.value)
    assert expected_digest in message
    assert actual_digest in message


def test_check_release_drift_rejects_stale_committed_datapackage(tmp_path: Path):
    dist_dir, manifest_path, snapshots_path, committed_manifest, committed_dp = setup_drift_fixture(
        tmp_path
    )
    package = json.loads(committed_dp.read_text())
    target = next(
        resource
        for resource in package["resources"]
        if resource["path"].endswith("/bng_entities.parquet")
    )
    target["hash"] = "sha256:" + "0" * 64
    committed_dp.write_text(json.dumps(package, indent=2) + "\n")

    with pytest.raises(RuntimeError, match="core asset bng_entities.parquet") as exc_info:
        release_packaging.check_release_drift(
            committed_manifest_path=committed_manifest,
            committed_datapackage_path=committed_dp,
            manifest_path=manifest_path,
            snapshots_path=snapshots_path,
            dist_dir=dist_dir,
            datapackage_path=tmp_path / "datapackage.json",
        )
    message = str(exc_info.value)
    assert "0" * 64 in message
    assert sha256_file(dist_dir / "bng_entities.parquet") in message


def test_check_release_drift_reports_root_datapackage_metadata_drift(tmp_path: Path):
    dist_dir, manifest_path, snapshots_path, committed_manifest, committed_dp = setup_drift_fixture(
        tmp_path
    )
    package = json.loads(committed_dp.read_text())
    package["version"] = "1999.01"
    committed_dp.write_text(json.dumps(package, indent=2) + "\n")

    with pytest.raises(RuntimeError, match="datapackage.json") as exc_info:
        release_packaging.check_release_drift(
            committed_manifest_path=committed_manifest,
            committed_datapackage_path=committed_dp,
            manifest_path=manifest_path,
            snapshots_path=snapshots_path,
            dist_dir=dist_dir,
            datapackage_path=tmp_path / "datapackage.json",
        )
    message = str(exc_info.value)
    assert "version" in message
    assert "1999.01" in message


def test_check_release_drift_reports_manifest_size_drift(tmp_path: Path):
    dist_dir, manifest_path, snapshots_path, committed_manifest, committed_dp = setup_drift_fixture(
        tmp_path
    )
    manifest = json.loads(manifest_path.read_text())
    manifest["outputs"]["bng_grid_100km"]["size_bytes"] += 1
    manifest_text = json.dumps(manifest, indent=2) + "\n"
    manifest_path.write_text(manifest_text)
    committed_manifest.write_text(manifest_text)

    with pytest.raises(RuntimeError, match="size drift") as exc_info:
        release_packaging.check_release_drift(
            committed_manifest_path=committed_manifest,
            committed_datapackage_path=committed_dp,
            manifest_path=manifest_path,
            snapshots_path=snapshots_path,
            dist_dir=dist_dir,
            datapackage_path=tmp_path / "datapackage.json",
        )
    message = str(exc_info.value)
    assert "bng_grid_100km.parquet" in message
    assert "committed" in message


def test_check_release_drift_hashes_each_core_asset_once(tmp_path: Path, monkeypatch):
    dist_dir, manifest_path, snapshots_path, committed_manifest, committed_dp = setup_drift_fixture(
        tmp_path
    )
    datapackage_path = tmp_path / "datapackage.json"
    real_sha256_file = release_packaging.sha256_file
    hashed: list[str] = []

    def _counting_sha256_file(path: Path) -> str:
        hashed.append(Path(path).name)
        return real_sha256_file(path)

    monkeypatch.setattr(release_packaging, "sha256_file", _counting_sha256_file)
    release_packaging.check_release_drift(
        committed_manifest_path=committed_manifest,
        committed_datapackage_path=committed_dp,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        dist_dir=dist_dir,
        datapackage_path=datapackage_path,
    )
    assert hashed
    assert len(hashed) == len(set(hashed))
    assert hashed.count("bng_grid_100km.parquet") == 1


def test_check_release_drift_ignores_tag_pinned_release_datapackage(tmp_path: Path):
    dist_dir, manifest_path, snapshots_path, committed_manifest, committed_dp = setup_drift_fixture(
        tmp_path
    )
    release_dir = dist_dir / "release" / "2026.12.3"
    release_packaging.generate_metadata(
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        datapackage_path=release_dir / "datapackage.json",
        sha256sums_path=release_dir / "SHA256SUMS",
        repo="owner/repo",
        base_url="https://github.com/owner/repo/releases/download/2026.12.3",
    )
    assert (release_dir / "datapackage.json").read_bytes() != (
        tmp_path / "datapackage.json"
    ).read_bytes()

    release_packaging.check_release_drift(
        committed_manifest_path=committed_manifest,
        committed_datapackage_path=committed_dp,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        dist_dir=dist_dir,
        datapackage_path=tmp_path / "datapackage.json",
    )


def test_publish_calver_release_stops_before_adapter_on_root_drift(tmp_path: Path):
    dist_dir, manifest_path, snapshots_path, committed_manifest, committed_dp = setup_drift_fixture(
        tmp_path
    )
    (dist_dir / "bng_grid_10km.parquet").write_bytes(b"drifted-grid")
    fake = FakeGitHubAdapter(release_url="https://github.com/owner/repo/releases/tag/2026.12.3")

    with pytest.raises(RuntimeError, match="core asset bng_grid_10km.parquet"):
        release_packaging.publish_calver_release(
            tag="2026.12.3",
            repo="owner/repo",
            dist_dir=dist_dir,
            manifest_path=manifest_path,
            snapshots_path=snapshots_path,
            datapackage_path=tmp_path / "datapackage.json",
            sha256sums_path=dist_dir / "SHA256SUMS",
            committed_manifest_path=committed_manifest,
            committed_datapackage_path=committed_dp,
            adapter=fake,
        )
    assert fake.calls == []
    assert not (dist_dir / "release").exists()
