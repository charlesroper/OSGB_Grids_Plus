"""Unit tests for ci_sync.py STE-80 reporting, alert deduplication, staging promotion, and CalVer."""

from __future__ import annotations

import json
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml

import ci_sync


def _manifest(
    *,
    boundary_sha: str = "11111111aaaa",
    fragments: int = 75000,
    tile_100_rows: int = 60,
    bridge_country_rows: int = 320000,
    grid_100_sha: str = "22222222bbbb",
) -> dict[str, Any]:
    return {
        "schema_version": "1.0",
        "extent": "gb_12nm",
        "built_at": "2026-12-16T01:00:00+00:00",
        "boundary_cache": {
            "path": "data/cache/gb_12nm_subdivided.parquet",
            "subdivided_fragments": fragments,
            "sha256": boundary_sha,
        },
        "outputs": {
            "bng_grid_100km": {
                "path": "dist/bng_grid_100km.parquet",
                "rows": tile_100_rows,
                "sha256": grid_100_sha,
            },
            "bng_grid_50km": {
                "path": "dist/bng_grid_50km.parquet",
                "rows": 204,
                "sha256": "33333333cccc",
            },
            "bng_grid_20km": {
                "path": "dist/bng_grid_20km.parquet",
                "rows": 1106,
                "sha256": "44444444dddd",
            },
            "bng_grid_10km": {
                "path": "dist/bng_grid_10km.parquet",
                "rows": 4130,
                "sha256": "55555555eeee",
            },
            "bng_grid_5km": {
                "path": "dist/bng_grid_5km.parquet",
                "rows": 15971,
                "sha256": "66666666ffff",
            },
            "bng_grid_2km": {
                "path": "dist/bng_grid_2km.parquet",
                "rows": 97680,
                "sha256": "777777770000",
            },
            "bng_grid_1km": {
                "path": "dist/bng_grid_1km.parquet",
                "rows": 387715,
                "sha256": "888888881111",
            },
            "bng_admin_bridge": {
                "path": "dist/bng_admin_bridge.parquet",
                "rows": bridge_country_rows,
                "sha256": "999999992222",
            },
            "osgb_grids_gpkg": {
                "path": "dist/osgb_grids.gpkg",
                "size_bytes": 1000,
                "sha256": "aaaa11112222",
            },
        },
        "enrichments": {
            "domains": {
                "country": {"bridge_rows": bridge_country_rows},
                "national_park": {"bridge_rows": 35000},
            }
        },
    }


def _snapshots(*, park_entities: int = 15, park_sha: str = "aaaa00001111") -> dict[str, Any]:
    return {
        "schema_version": "1.0",
        "domains": {
            "country": {
                "name": "GB Countries",
                "entity_count": 3,
                "sources": [{"source": "https://example.test/country"}],
                "subdivided": {"sha256": "cccc00001111"},
            },
            "national_park": {
                "name": "National Parks",
                "entity_count": park_entities,
                "sources": [{"source": "https://example.test/parks"}],
                "subdivided": {"sha256": park_sha},
            },
            "national_landscape": {
                "name": "National Landscapes",
                "entity_count": 78,
                "sources": [
                    {"source": "https://example.test/england_aonb"},
                    {"source": "https://example.test/wales_aonb"},
                    {"source": "https://example.test/scotland_nsa"},
                ],
                "subdivided": {"sha256": "dddd00001111"},
            },
        },
    }


def test_render_data_diff_and_pr_body_ste80_clarity():
    old_m = _manifest(tile_100_rows=60, bridge_country_rows=320000, grid_100_sha="22222222bbbb")
    new_m = _manifest(tile_100_rows=61, bridge_country_rows=320150, grid_100_sha="ffff99990000")
    old_m["outputs"]["bng_admin_bridge_vice_county"] = {"rows": 10, "sha256": "aaaa"}
    new_m["outputs"]["bng_admin_bridge_vice_county"] = {"rows": 12, "sha256": "bbbb"}
    old_m["outputs"]["bng_entities"] = {"rows": 1057, "sha256": "cccc"}
    new_m["outputs"]["bng_entities"] = {"rows": 1058, "sha256": "dddd"}
    old_m["outputs"]["osgb_vice_counties_gpkg"] = {"sha256": "eeee"}
    new_m["outputs"]["osgb_vice_counties_gpkg"] = {"sha256": "ffff"}
    old_s = _snapshots(park_entities=15, park_sha="aaaa00001111")
    new_s = _snapshots(park_entities=16, park_sha="bbbb99998888")

    diff_md = ci_sync.render_data_diff_markdown(old_m, new_m, old_s, new_s)
    assert "national_park" in diff_md
    assert "15 -> 16" in diff_md
    assert "320,000 -> 320,150" in diff_md
    assert "60 -> 61" in diff_md
    assert "aaaa0000 -> bbbb9999" in diff_md
    assert "| `bng_admin_bridge_vice_county` | 10 -> 12 | `aaaa -> bbbb` |" in diff_md
    assert "| `bng_entities` | 1,057 -> 1,058 | `cccc -> dddd` |" in diff_md
    assert "| `osgb_vice_counties_gpkg` | — -> — | `eeee -> ffff` |" in diff_md

    # Every non-manifest core release asset must appear in render_data_diff_markdown.
    from pipeline_common import core_release_assets

    for asset_path in core_release_assets(
        Path("dist"), Path("manifest.json"), Path("enrichment_snapshots.json")
    ):
        if asset_path.suffix == ".json":
            continue
        key = (
            asset_path.stem
            if asset_path.suffix == ".parquet"
            else asset_path.name.replace(".", "_")
        )
        assert f"| `{key}` |" in diff_md, f"render_data_diff_markdown missing output {key!r}"

    body = ci_sync.render_pr_body(
        old_m,
        new_m,
        old_s,
        new_s,
        failures=[{"domain": "itl1", "stage": "ingest", "error": "HTTP 503"}],
        repo="charlesroper/OSGB_Grids_Plus",
    )
    assert "offline" not in body.lower()
    for term in ("Domain", "Entity", "Boundary Snapshot", "Administrative Bridge", "Grid Tile"):
        assert f"**{term}**" in body
    assert "GLOSSARY.md" in body
    assert "docs/RUNBOOK.md" in body
    assert (
        "--release-base-url https://github.com/charlesroper/OSGB_Grids_Plus/releases/download/boundaries-cache-staging"
        in body
    )
    assert "itl1" in body
    assert "pipeline-alert" in body
    assert "YYYY.0M.MICRO" in body


def test_upsert_pipeline_alert_creates_once_and_comments_on_repeat(monkeypatch):
    cmds: list[list[str]] = []
    existing_issues: list[dict[str, Any]] = []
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

    body = ci_sync.render_alert_body(
        alert_key="domain:itl1",
        title="[pipeline-alert] Upstream fetch failed for itl1",
        domain="itl1",
        stage="ingest",
        error="URLError: HTTP 503",
        run_url="https://github.com/owner/repo/actions/runs/1",
        repo="owner/repo",
    )
    url1 = ci_sync.upsert_pipeline_alert(
        repo="owner/repo",
        alert_key="domain:itl1",
        title="[pipeline-alert] Upstream fetch failed for itl1",
        body=body,
        run_cmd=_fake_run,
    )
    assert url1 == "https://github.com/owner/repo/issues/42"
    assert any(c[:3] == ["gh", "label", "create"] for c in cmds)
    assert sum(1 for c in cmds if c[:3] == ["gh", "issue", "create"]) == 1

    url2 = ci_sync.upsert_pipeline_alert(
        repo="owner/repo",
        alert_key="domain:itl1",
        title="[pipeline-alert] Upstream fetch failed for itl1",
        body=body,
        run_cmd=_fake_run,
    )
    assert url2 == "https://github.com/owner/repo/issues/42"
    assert sum(1 for c in cmds if c[:3] == ["gh", "issue", "create"]) == 1
    assert sum(1 for c in cmds if c[:3] == ["gh", "issue", "comment"]) == 1


def test_compute_next_calver_increments_same_month_micro():
    dec_16 = datetime(2026, 12, 16, 10, 0, tzinfo=timezone.utc)
    assert ci_sync.compute_next_calver([], now=dec_16) == "2026.12.0"
    assert ci_sync.compute_next_calver(["boundaries-cache", "2026.11.3"], now=dec_16) == "2026.12.0"
    assert ci_sync.compute_next_calver(["2026.12.0"], now=dec_16) == "2026.12.1"
    assert (
        ci_sync.compute_next_calver(
            ["2026.12.0", "2026.12.9", "2026.12.10", "v2026.12.99"], now=dec_16
        )
        == "2026.12.11"
    )


def test_render_step_summary_handles_no_change_and_release_modes():
    no_change = ci_sync.render_step_summary(
        mode="monthly-sync",
        status="no_changes",
        probe_report={
            "checked_at": "2026-12-16T06:00:00+00:00",
            "has_changes": False,
            "probes": [
                {
                    "target": "os_boundary_line",
                    "changed": False,
                    "status": "unchanged",
                    "detail": "md5=abc",
                }
            ],
            "probe_errors": [],
        },
    )
    assert "No upstream changes" in no_change
    assert "os_boundary_line" in no_change
    assert "**Domain**" in no_change
    assert "offline" not in no_change.lower()

    rel_summary = ci_sync.render_step_summary(
        mode="release",
        status="published",
        promoted_assets=["itl1.parquet", "itl1_subdivided.parquet"],
        skipped_assets=["country.parquet"],
        verify_status="passed",
        release_tag="2026.12.0",
        release_url="https://github.com/charlesroper/OSGB_Grids_Plus/releases/tag/2026.12.0",
    )
    assert "2026.12.0" in rel_summary
    assert "itl1.parquet" in rel_summary
    assert "country.parquet" in rel_summary
    assert "offline" not in rel_summary.lower()


def test_cli_main_dispatches_next_calver_and_diff_summary(tmp_path: Path, capsys, monkeypatch):
    def _fake_run(cmd: list[str], **kwargs):
        if cmd[:3] == ["gh", "release", "list"]:
            payload = [{"tagName": "boundaries-cache"}, {"tagName": "2026.12.0"}]
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(payload), stderr="")
        raise AssertionError(f"Unexpected cmd: {cmd}")

    monkeypatch.setattr(ci_sync.subprocess, "run", _fake_run)
    monkeypatch.setattr(
        ci_sync, "_utc_now", lambda: datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc)
    )
    rc = ci_sync.main(["next-calver", "--repo", "owner/repo"])
    assert rc == 0
    assert capsys.readouterr().out.strip() == "2026.12.1"

    old_m = tmp_path / "old_manifest.json"
    new_m = tmp_path / "new_manifest.json"
    old_s = tmp_path / "old_snapshots.json"
    new_s = tmp_path / "new_snapshots.json"
    out_md = tmp_path / "pr_body.md"
    old_m.write_text(json.dumps(_manifest(tile_100_rows=60)))
    new_m.write_text(json.dumps(_manifest(tile_100_rows=61)))
    old_s.write_text(json.dumps(_snapshots(park_entities=15)))
    new_s.write_text(json.dumps(_snapshots(park_entities=16)))

    rc2 = ci_sync.main(
        [
            "diff-summary",
            "--old-manifest",
            str(old_m),
            "--new-manifest",
            str(new_m),
            "--old-snapshots",
            str(old_s),
            "--new-snapshots",
            str(new_s),
            "--out",
            str(out_md),
        ]
    )
    assert rc2 == 0
    assert "60 -> 61" in out_md.read_text()

    sum_md = tmp_path / "step_summary.md"
    rc3 = ci_sync.main(
        [
            "step-summary",
            "--mode",
            "monthly-sync",
            "--status",
            "no_changes",
            "--out",
            str(sum_md),
        ]
    )
    assert rc3 == 0
    assert "No upstream changes" in sum_md.read_text()


def test_workflows_contain_required_triggers_permissions_and_safeguards():
    repo_root = Path(__file__).resolve().parent.parent
    sync_yml = (repo_root / ".github" / "workflows" / "monthly-boundary-sync.yml").read_text()
    release_yml = (repo_root / ".github" / "workflows" / "release.yml").read_text()

    assert "cron: '0 6 1 * *'" in sync_yml
    assert "workflow_dispatch:" in sync_yml
    assert "run_benchmark:" in sync_yml
    assert "--resolutions 100km 50km 20km 10km" in sync_yml
    assert "--force-with-lease" in sync_yml
    assert "boundaries-cache-staging" in sync_yml
    assert "GITHUB_STEP_SUMMARY" in sync_yml
    assert "::group::" in sync_yml
    assert "FIELD_NOTES.md" not in sync_yml

    assert "paths:\n      - 'manifest.json'" in release_yml
    assert "promote-staging" in release_yml
    assert "generate-metadata" in release_yml
    assert "--prev-manifest" in release_yml
    assert "--prev-snapshots" in release_yml
    assert "next-calver" in release_yml
    assert "publish-release" in release_yml
    assert "verify_pipeline.py" in release_yml
    assert "GITHUB_STEP_SUMMARY" in release_yml
    assert "::group::" in release_yml
    assert "git push" not in release_yml

    assert "generate-metadata" in sync_yml
    assert "datapackage.json" in sync_yml

    ci_yml = (repo_root / ".github" / "workflows" / "ci.yml").read_text()
    assert "uv sync --dev --group publish" in ci_yml

    rel_parsed = yaml.safe_load(release_yml)
    assert rel_parsed["jobs"]["release"]["outputs"]["tag"] == "${{ steps.publish.outputs.tag }}"
    hf_job = rel_parsed["jobs"]["sync-huggingface"]
    assert hf_job["needs"] == ["release"]
    assert hf_job["continue-on-error"] is True
    assert hf_job["permissions"] == {"contents": "read"}
    assert "HF_TOKEN" in release_yml
    assert "uv sync --group publish" in release_yml
    assert "ci_sync.py sync-huggingface" in release_yml
    assert "osgb_grids.gpkg" not in release_yml
    assert "skipped" in release_yml


def test_has_meaningful_data_diff_and_fetch_boundaries_alert_command():
    m_old = _manifest(boundary_sha="1111")
    m_same_hash = _manifest(boundary_sha="1111")
    m_same_hash["built_at"] = "2027-01-01T00:00:00+00:00"
    s_old = _snapshots(park_sha="aaaa")
    s_same_hash = _snapshots(park_sha="aaaa")
    s_same_hash["domains"]["national_park"]["fetched_at"] = "2027-01-01T00:00:00+00:00"
    assert ci_sync.has_meaningful_data_diff(m_old, m_same_hash, s_old, s_same_hash) is False

    s_new = _snapshots(park_sha="bbbb")
    assert ci_sync.has_meaningful_data_diff(m_old, m_same_hash, s_old, s_new) is True

    alert_md = ci_sync.render_alert_body(
        alert_key="stage:fetch_boundaries",
        title="[pipeline-alert] Core 12NM boundary fetch failed",
        domain="gb_12nm_boundaries",
        stage="fetch_boundaries",
        error="HTTP 502",
        diff_text="old -> new",
    )
    assert "uv run fetch_boundaries.py --force --publish" in alert_md
    assert "--domain gb_12nm_boundaries" not in alert_md
    assert "old -> new" in alert_md


def test_cli_main_dispatches_alert_has_data_diff_promote_and_publish(
    tmp_path: Path, capsys, monkeypatch
):
    m_old = tmp_path / "old_m.json"
    m_new = tmp_path / "new_m.json"
    s_old = tmp_path / "old_s.json"
    s_new = tmp_path / "new_s.json"
    m_old.write_text(json.dumps(_manifest(boundary_sha="1111")))
    m_new.write_text(json.dumps(_manifest(boundary_sha="1111")))
    s_old.write_text(json.dumps(_snapshots(park_sha="aaaa")))
    s_new.write_text(json.dumps(_snapshots(park_sha="aaaa")))
    assert (
        ci_sync.main(
            [
                "has-data-diff",
                "--old-manifest",
                str(m_old),
                "--new-manifest",
                str(m_new),
                "--old-snapshots",
                str(s_old),
                "--new-snapshots",
                str(s_new),
            ]
        )
        == 1
    )

    err_file = tmp_path / "err.log"
    err_file.write_text("assert 15 == 16")
    diff_file = tmp_path / "diff.md"
    diff_file.write_text("| national_park | 15 -> 16 |")
    seen_alert: dict[str, Any] = {}

    def _fake_upsert(**kwargs):
        seen_alert.update(kwargs)
        return "https://github.com/owner/repo/issues/99"

    monkeypatch.setattr(ci_sync, "upsert_pipeline_alert", _fake_upsert)
    assert (
        ci_sync.main(
            [
                "alert",
                "--repo",
                "owner/repo",
                "--alert-key",
                "stage:verify_pipeline",
                "--title",
                "Verify failed",
                "--stage",
                "verify_pipeline",
                "--error-file",
                str(err_file),
                "--diff-file",
                str(diff_file),
                "--run-url",
                "https://github.com/owner/repo/actions/runs/5",
            ]
        )
        == 0
    )
    assert "assert 15 == 16" in seen_alert["body"]
    assert "| national_park | 15 -> 16 |" in seen_alert["body"]
    assert "https://github.com/owner/repo/issues/99" in capsys.readouterr().out

    promote_out = tmp_path / "promote.json"
    monkeypatch.setattr(
        ci_sync,
        "promote_staging_assets",
        lambda **kw: {"status": "ok", "promoted": ["a.parquet"], "skipped": []},
    )
    assert (
        ci_sync.main(
            [
                "promote-staging",
                "--repo",
                "owner/repo",
                "--staging-tag",
                "boundaries-cache-staging",
                "--target-tag",
                "boundaries-cache",
                "--json-out",
                str(promote_out),
            ]
        )
        == 0
    )
    assert json.loads(promote_out.read_text())["promoted"] == ["a.parquet"]

    rel_out = tmp_path / "release.json"
    monkeypatch.setattr(
        ci_sync,
        "publish_calver_release",
        lambda **kw: f"https://github.com/{kw['repo']}/releases/tag/{kw['tag']}",
    )
    assert (
        ci_sync.main(
            [
                "publish-release",
                "--tag",
                "2026.12.0",
                "--repo",
                "owner/repo",
                "--json-out",
                str(rel_out),
            ]
        )
        == 0
    )
    assert json.loads(rel_out.read_text())["tag"] == "2026.12.0"


def test_publish_calver_release_uploads_split_bridge_and_entities_assets(
    tmp_path: Path, monkeypatch
):
    dist_dir = tmp_path / "dist"
    dist_dir.mkdir()
    for layer in ci_sync.GRID_LAYER_ORDER:
        (dist_dir / f"{layer}.parquet").write_bytes(b"g")
    for extra in (
        "bng_admin_bridge.parquet",
        "bng_admin_bridge_vice_county.parquet",
        "bng_entities.parquet",
        "osgb_grids.gpkg",
        "osgb_vice_counties.gpkg",
    ):
        (dist_dir / extra).write_bytes(b"x")
    manifest = _manifest()
    manifest["outputs"]["bng_admin_bridge_vice_county"] = {"rows": 346955}
    manifest["outputs"]["bng_entities"] = {"rows": 1057}
    manifest["outputs"]["osgb_vice_counties_gpkg"] = {"boundary_rows": 111, "bridge_rows": 346955}
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest))
    snapshots_path = tmp_path / "enrichment_snapshots.json"
    snapshots_path.write_text(json.dumps(_snapshots()) + "\n")
    datapackage_path = tmp_path / "datapackage.json"
    sha256sums_path = dist_dir / "SHA256SUMS"

    captured_cmds: list[list[str]] = []
    uploaded_assets: list[str] = []

    def fake_run(cmd: list[str], **_kw: Any) -> subprocess.CompletedProcess[str]:
        captured_cmds.append(cmd)
        return subprocess.CompletedProcess(
            cmd, 0, stdout="https://github.com/owner/repo/releases/tag/2026.12.2\n", stderr=""
        )

    monkeypatch.setattr(ci_sync.subprocess, "run", fake_run)
    monkeypatch.setattr(
        ci_sync,
        "publish_release_assets",
        lambda assets, **_kw: uploaded_assets.extend(p.name for p in assets),
    )

    url = ci_sync.publish_calver_release(
        tag="2026.12.2",
        repo="owner/repo",
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        datapackage_path=datapackage_path,
        sha256sums_path=sha256sums_path,
    )
    assert url == "https://github.com/owner/repo/releases/tag/2026.12.2"
    expected_assets = {
        *(f"{layer}.parquet" for layer in ci_sync.GRID_LAYER_ORDER),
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
    assert set(uploaded_assets) == expected_assets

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
        assert digest == ci_sync.sha256_file(path)

    notes = captured_cmds[0][captured_cmds[0].index("--notes") + 1]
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
    assert ci_sync.sha256_file(sha256sums_path) in notes
    assert "MIT" in notes
    assert "CC-BY-4.0" in notes
    assert "OGL-UK-3.0" in notes
    assert "GPL-3.0-only" in notes
    assert (
        "For pipeline, code, and documentation changes, see "
        "[`CHANGELOG.md`](https://github.com/owner/repo/blob/main/CHANGELOG.md)."
    ) in notes


def test_render_release_notes_includes_data_diff_for_changed_and_unchanged(tmp_path: Path):
    asset = tmp_path / "bng_grid_100km.parquet"
    asset.write_bytes(b"g")
    old_m = _manifest(boundary_sha="11111111aaaa", tile_100_rows=60)
    old_s = _snapshots(park_entities=15, park_sha="aaaa00001111")

    unchanged = ci_sync.render_release_notes(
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

    new_m = _manifest(boundary_sha="11111111aaaa", tile_100_rows=61)
    new_s = _snapshots(park_entities=16, park_sha="bbbb99998888")
    changed = ci_sync.render_release_notes(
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


def test_cli_main_publish_release_forwards_prev_manifests(tmp_path: Path, monkeypatch):
    prev_m = tmp_path / "prev_manifest.json"
    prev_s = tmp_path / "prev_snapshots.json"
    prev_m.write_text("{}\n")
    prev_s.write_text("{}\n")
    rel_out = tmp_path / "release.json"
    seen: dict[str, Any] = {}

    def _fake_publish(**kw: Any) -> str:
        seen.update(kw)
        return "https://github.com/owner/repo/releases/tag/2026.12.4"

    monkeypatch.setattr(ci_sync, "publish_calver_release", _fake_publish)
    rc = ci_sync.main(
        [
            "publish-release",
            "--tag",
            "2026.12.4",
            "--repo",
            "owner/repo",
            "--prev-manifest",
            str(prev_m),
            "--prev-snapshots",
            str(prev_s),
            "--json-out",
            str(rel_out),
        ]
    )
    assert rc == 0
    assert seen["prev_manifest_path"] == prev_m
    assert seen["prev_snapshots_path"] == prev_s


def test_cli_main_dispatches_generate_metadata(tmp_path: Path, monkeypatch):
    dist_dir = tmp_path / "dist"
    dist_dir.mkdir()
    for layer in ci_sync.GRID_LAYER_ORDER:
        (dist_dir / f"{layer}.parquet").write_bytes(b"g")
    for extra in (
        "bng_admin_bridge.parquet",
        "bng_admin_bridge_vice_county.parquet",
        "bng_entities.parquet",
        "osgb_grids.gpkg",
        "osgb_vice_counties.gpkg",
    ):
        (dist_dir / extra).write_bytes(b"x")
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(_manifest()))
    snapshots_path = tmp_path / "enrichment_snapshots.json"
    snapshots_path.write_text(json.dumps(_snapshots()) + "\n")
    dp_out = tmp_path / "datapackage.json"
    sums_out = dist_dir / "SHA256SUMS"

    rc = ci_sync.main(
        [
            "generate-metadata",
            "--dist-dir",
            str(dist_dir),
            "--manifest",
            str(manifest_path),
            "--snapshots",
            str(snapshots_path),
            "--datapackage-out",
            str(dp_out),
            "--sha256sums-out",
            str(sums_out),
            "--repo",
            "owner/repo",
            "--version",
            "2026.12",
        ]
    )
    assert rc == 0
    dp = json.loads(dp_out.read_text())
    assert dp["version"] == "2026.12"
    assert sums_out.exists()
    assert f"{ci_sync.sha256_file(dp_out)}  datapackage.json" in sums_out.read_text()

    # publish_calver_release reuses pre-generated datapackage.json and SHA256SUMS
    dp_out.write_text(dp_out.read_text().replace("2026.12", "2026.12-pinned"))
    assert "2026.12-pinned" in dp_out.read_text()
    called: list[str] = []
    monkeypatch.setattr(
        ci_sync,
        "generate_metadata",
        lambda **_kw: called.append("regen"),
    )
    monkeypatch.setattr(
        ci_sync,
        "publish_release_assets",
        lambda _assets, **_kw: None,
    )
    monkeypatch.setattr(
        ci_sync.subprocess,
        "run",
        lambda cmd, **_kw: subprocess.CompletedProcess(
            cmd, 0, stdout="https://github.com/owner/repo/releases/tag/2026.12.3\n", stderr=""
        ),
    )
    ci_sync.publish_calver_release(
        tag="2026.12.3",
        repo="owner/repo",
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        datapackage_path=dp_out,
        sha256sums_path=sums_out,
    )
    assert called == []


def _setup_release_fixture(tmp_path: Path) -> tuple[Path, Path, Path, Path, Path]:
    dist_dir = tmp_path / "dist"
    dist_dir.mkdir()
    for layer in ci_sync.GRID_LAYER_ORDER:
        (dist_dir / f"{layer}.parquet").write_bytes(b"g")
    for extra in (
        "bng_admin_bridge.parquet",
        "bng_admin_bridge_vice_county.parquet",
        "bng_entities.parquet",
        "osgb_grids.gpkg",
        "osgb_vice_counties.gpkg",
    ):
        (dist_dir / extra).write_bytes(b"x")
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(_manifest(tile_100_rows=61)))
    snapshots_path = tmp_path / "enrichment_snapshots.json"
    snapshots_path.write_text(json.dumps(_snapshots(park_entities=16, park_sha="bbbb99998888")))
    dp_path = tmp_path / "datapackage.json"
    sums_path = dist_dir / "SHA256SUMS"
    ci_sync.generate_metadata(
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        datapackage_path=dp_path,
        sha256sums_path=sums_path,
        repo="owner/repo",
    )
    return dist_dir, manifest_path, snapshots_path, dp_path, sums_path


def test_publish_calver_release_dry_run_returns_notes_without_side_effects(
    tmp_path: Path, monkeypatch
):
    dist_dir, manifest_path, snapshots_path, dp_path, sums_path = _setup_release_fixture(tmp_path)
    prev_m = tmp_path / "prev_manifest.json"
    prev_s = tmp_path / "prev_snapshots.json"
    prev_m.write_text(json.dumps(_manifest(tile_100_rows=60)))
    prev_s.write_text(json.dumps(_snapshots(park_entities=15, park_sha="aaaa00001111")))

    dp_before = dp_path.read_bytes()
    sums_before = sums_path.read_bytes()

    captured_notes: list[str] = []

    def _capture_run(cmd: list[str], **_kw: Any) -> subprocess.CompletedProcess[str]:
        if "create" in cmd:
            captured_notes.append(cmd[cmd.index("--notes") + 1])
        return subprocess.CompletedProcess(
            cmd, 0, stdout="https://github.com/owner/repo/releases/tag/2026.12.5\n", stderr=""
        )

    monkeypatch.setattr(ci_sync.subprocess, "run", _capture_run)
    monkeypatch.setattr(ci_sync, "publish_release_assets", lambda _assets, **_kw: None)
    real_url = ci_sync.publish_calver_release(
        tag="2026.12.5",
        repo="owner/repo",
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        datapackage_path=dp_path,
        sha256sums_path=sums_path,
        prev_manifest_path=prev_m,
        prev_snapshots_path=prev_s,
    )
    assert real_url == "https://github.com/owner/repo/releases/tag/2026.12.5"
    assert len(captured_notes) == 1

    def _forbid(*_a: Any, **_kw: Any) -> Any:
        raise AssertionError("side effect invoked during dry_run=True")

    monkeypatch.setattr(ci_sync.subprocess, "run", _forbid)
    monkeypatch.setattr(ci_sync, "publish_release_assets", _forbid)
    monkeypatch.setattr(ci_sync, "generate_metadata", _forbid)

    preview = ci_sync.publish_calver_release(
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
    )
    assert preview == captured_notes[0]
    assert "### What changed in the data" in preview
    assert "15 -> 16" in preview
    assert "60 -> 61" in preview
    assert dp_path.read_bytes() == dp_before
    assert sums_path.read_bytes() == sums_before


@pytest.mark.parametrize("missing_kind", ["core", "datapackage", "sha256sums"])
def test_publish_calver_release_dry_run_fails_on_missing_inputs(
    tmp_path: Path, monkeypatch, missing_kind: str
):
    dist_dir, manifest_path, snapshots_path, dp_path, sums_path = _setup_release_fixture(tmp_path)
    target = {
        "core": dist_dir / "bng_grid_100km.parquet",
        "datapackage": dp_path,
        "sha256sums": sums_path,
    }[missing_kind]
    target.unlink()

    def _forbid(*_a: Any, **_kw: Any) -> Any:
        raise AssertionError("side effect invoked during dry_run=True")

    monkeypatch.setattr(ci_sync.subprocess, "run", _forbid)
    monkeypatch.setattr(ci_sync, "publish_release_assets", _forbid)
    monkeypatch.setattr(ci_sync, "generate_metadata", _forbid)

    with pytest.raises(FileNotFoundError):
        ci_sync.publish_calver_release(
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


def test_cli_main_publish_release_dry_run(tmp_path: Path, monkeypatch, capsys):
    _setup_release_fixture(tmp_path)
    prev_m = tmp_path / "prev_manifest.json"
    prev_s = tmp_path / "prev_snapshots.json"
    prev_m.write_text(json.dumps(_manifest(tile_100_rows=60)))
    prev_s.write_text(json.dumps(_snapshots(park_entities=15, park_sha="aaaa00001111")))
    rel_out = tmp_path / "release.json"

    def _forbid(*_a: Any, **_kw: Any) -> Any:
        raise AssertionError("side effect invoked during --dry-run")

    monkeypatch.setattr(ci_sync.subprocess, "run", _forbid)
    monkeypatch.setattr(ci_sync, "publish_release_assets", _forbid)
    monkeypatch.setattr(ci_sync, "generate_metadata", _forbid)
    monkeypatch.chdir(tmp_path)

    rc = ci_sync.main(
        [
            "publish-release",
            "--tag",
            "2026.12.5",
            "--repo",
            "owner/repo",
            "--prev-manifest",
            str(prev_m),
            "--prev-snapshots",
            str(prev_s),
            "--json-out",
            str(rel_out),
            "--dry-run",
        ]
    )
    assert rc == 0
    out = capsys.readouterr().out
    assert out.startswith("## OSGB Grids Plus 2026.12.5\n")
    assert out.endswith("\n")
    assert not out.endswith("\n\n")
    assert "### What changed in the data" in out
    assert "15 -> 16" in out
    assert json.loads(rel_out.read_text()) == {"tag": "2026.12.5", "dry_run": True, "url": None}


def _parse_hf_frontmatter(card_text: str) -> tuple[dict[str, Any], str]:
    assert card_text.startswith("---\n")
    _, fm_raw, body = card_text.split("---\n", 2)
    meta = yaml.safe_load(fm_raw)
    assert isinstance(meta, dict)
    return meta, body


def test_render_hf_dataset_card_frontmatter_configs_and_licences():
    manifest = _manifest()
    manifest["crs"] = "EPSG:27700"
    manifest["outputs"]["bng_admin_bridge_vice_county"] = {"rows": 346955}
    manifest["outputs"]["bng_entities"] = {"rows": 1057}

    permissive_card = ci_sync.render_hf_dataset_card(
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
        *ci_sync.GRID_LAYER_ORDER,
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

    vc_card = ci_sync.render_hf_dataset_card(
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


def _make_hf_fixture_tree(tmp_path: Path) -> dict[str, Any]:
    dist_dir = tmp_path / "dist"
    dist_dir.mkdir(parents=True)
    for layer in ci_sync.GRID_LAYER_ORDER:
        (dist_dir / f"{layer}.parquet").write_bytes(f"grid:{layer}".encode())
    (dist_dir / "bng_admin_bridge.parquet").write_bytes(b"bridge-permissive")
    (dist_dir / "bng_admin_bridge_vice_county.parquet").write_bytes(b"bridge-vice-county")
    (dist_dir / "bng_entities.parquet").write_bytes(b"entities")
    (dist_dir / "osgb_grids.gpkg").write_bytes(b"huge-gpkg")
    (dist_dir / "osgb_vice_counties.gpkg").write_bytes(b"vc-gpkg")
    sums_path = dist_dir / "SHA256SUMS"
    sums_path.write_text("deadbeef  bng_admin_bridge.parquet\n")

    manifest = _manifest()
    manifest["crs"] = "EPSG:27700"
    manifest["outputs"]["bng_admin_bridge_vice_county"] = {"rows": 346955}
    manifest["outputs"]["bng_entities"] = {"rows": 1057}
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest))

    snapshots_path = tmp_path / "enrichment_snapshots.json"
    snapshots_path.write_text(json.dumps(_snapshots()) + "\n")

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

    ci_sync.stage_hf_repo(variant="permissive", tag="2026.12.2", stage_dir=p_dir, **fx)
    p_files = {p.relative_to(p_dir).as_posix() for p in p_dir.rglob("*") if p.is_file()}
    expected_permissive = {
        *(f"{layer}.parquet" for layer in ci_sync.GRID_LAYER_ORDER),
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

    ci_sync.stage_hf_repo(variant="vice_county", tag="2026.12.2", stage_dir=v_dir, **fx)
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
        ci_sync.stage_hf_repo(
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


def test_sync_huggingface_mirror_and_cli_dispatch(tmp_path: Path, capsys, monkeypatch):
    fx = _make_hf_fixture_tree(tmp_path)
    fake_api = _FakeHfApi()

    result = ci_sync.sync_huggingface_mirror(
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
        ci_sync.sync_huggingface_mirror(
            tag="2026.12.2",
            hf_repo="owner/osgb-grids-plus",
            hf_vice_county_repo="owner/osgb-grids-plus-vice-county",
            repo="owner/repo",
            api=untouched_api,
            **partial_fx,
        )
    assert untouched_api.calls == []

    json_out = tmp_path / "hf_sync.json"
    seen: dict[str, Any] = {}

    def _fake_sync(**kw: Any) -> dict[str, Any]:
        seen.update(kw)
        return {"status": "synced", "tag": kw["tag"], "repos": {}}

    monkeypatch.setattr(ci_sync, "sync_huggingface_mirror", _fake_sync)
    monkeypatch.setenv("HF_TOKEN", "")
    rc_empty = ci_sync.main(["sync-huggingface", "--tag", "2026.12.5"])
    assert rc_empty == 0
    assert seen["token"] is None

    monkeypatch.setenv("HF_TOKEN", "hf_test_token")
    rc = ci_sync.main(
        [
            "sync-huggingface",
            "--tag",
            "2026.12.5",
            "--repo",
            "owner/repo",
            "--hf-repo",
            "owner/primary",
            "--hf-vice-county-repo",
            "owner/vc",
            "--dist-dir",
            str(fx["dist_dir"]),
            "--manifest",
            str(fx["manifest_path"]),
            "--snapshots",
            str(fx["snapshots_path"]),
            "--datapackage",
            str(fx["datapackage_path"]),
            "--sha256sums",
            str(fx["sha256sums_path"]),
            "--notice",
            str(fx["notice_path"]),
            "--licences-dir",
            str(fx["licences_dir"]),
            "--json-out",
            str(json_out),
        ]
    )
    assert rc == 0
    assert seen == {
        "tag": "2026.12.5",
        "token": "hf_test_token",
        "repo": "owner/repo",
        "hf_repo": "owner/primary",
        "hf_vice_county_repo": "owner/vc",
        "dist_dir": fx["dist_dir"],
        "manifest_path": fx["manifest_path"],
        "snapshots_path": fx["snapshots_path"],
        "datapackage_path": fx["datapackage_path"],
        "sha256sums_path": fx["sha256sums_path"],
        "notice_path": fx["notice_path"],
        "licences_dir": fx["licences_dir"],
    }
    assert json.loads(json_out.read_text())["tag"] == "2026.12.5"
    assert '"status": "synced"' in capsys.readouterr().out
