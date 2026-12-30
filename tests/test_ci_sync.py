"""CLI router tests for ci_sync.py dispatch and workflow safeguards."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest
import yaml

import ci_helpers.hf_mirror as hf_mirror
import ci_helpers.release_packaging as release_packaging
import ci_sync
from pipeline_common import GRID_LAYER_ORDER, sha256_file
from tests.ci_fixtures import (
    forbid_side_effects,
    make_manifest,
    make_snapshots,
    setup_drift_fixture,
    setup_promotion_metadata,
    setup_release_fixture,
)
from tests.github_fake import FakeGitHubAdapter


def test_cli_main_dispatches_next_calver_and_diff_summary(tmp_path: Path, capsys, monkeypatch):
    fake = FakeGitHubAdapter(release_tags=["boundaries-cache", "2026.12.0"])
    monkeypatch.setattr(
        release_packaging,
        "_utc_now",
        lambda: datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc),
    )
    rc = ci_sync.main(["next-calver", "--repo", "owner/repo"], adapter=fake)
    assert rc == 0
    assert capsys.readouterr().out.strip() == "2026.12.1"
    assert fake.calls == [("list_release_tags", {})]

    old_m = tmp_path / "old_manifest.json"
    new_m = tmp_path / "new_manifest.json"
    old_s = tmp_path / "old_snapshots.json"
    new_s = tmp_path / "new_snapshots.json"
    out_md = tmp_path / "pr_body.md"
    old_m.write_text(json.dumps(make_manifest(tile_100_rows=60)))
    new_m.write_text(json.dumps(make_manifest(tile_100_rows=61)))
    old_s.write_text(json.dumps(make_snapshots(park_entities=15)))
    new_s.write_text(json.dumps(make_snapshots(park_entities=16)))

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

    sync_parsed = yaml.safe_load(sync_yml)
    sync_triggers = sync_parsed[True]
    assert sync_triggers["pull_request"] == {"types": ["closed"], "branches": ["main"]}
    assert "github.event_name != 'pull_request'" in sync_parsed["jobs"]["benchmark"]["if"]
    assert "github.event_name != 'pull_request'" in sync_parsed["jobs"]["sync"]["if"]
    cleanup_job = sync_parsed["jobs"]["cleanup-staging"]
    assert "github.event_name == 'pull_request'" in cleanup_job["if"]
    assert "github.event.pull_request.merged == false" in cleanup_job["if"]
    assert "github.head_ref == 'sync/monthly-boundaries'" in cleanup_job["if"]
    assert "ci_sync.py cleanup-staging" in sync_yml

    rel_parsed = yaml.safe_load(release_yml)
    assert rel_parsed["jobs"]["release"]["outputs"]["tag"] == "${{ steps.publish.outputs.tag }}"
    hf_job = rel_parsed["jobs"]["sync-huggingface"]
    assert hf_job["needs"] == ["release"]
    assert hf_job["continue-on-error"] is True
    assert hf_job["permissions"] == {"contents": "read"}
    assert "HF_TOKEN" in release_yml
    assert "uv sync --group publish" in release_yml
    assert "ci_sync.py sync-huggingface" in release_yml
    assert "import ci_sync\n" not in sync_yml
    assert "ci_reporting.render_data_diff_markdown(" in sync_yml
    assert "osgb_grids.gpkg" not in release_yml
    assert "skipped" in release_yml

    python_version = (repo_root / ".python-version").read_text().strip()
    assert python_version.startswith("3.14.") and len(python_version.split(".")) == 3

    pages_parsed = yaml.safe_load((repo_root / ".github" / "workflows" / "pages.yml").read_text())
    for wf_name, parsed in (
        ("ci.yml", yaml.safe_load(ci_yml)),
        ("monthly-boundary-sync.yml", sync_parsed),
        ("pages.yml", pages_parsed),
        ("release.yml", rel_parsed),
    ):
        assert parsed.get("env", {}).get("UV_PYTHON_PREFERENCE") == "only-managed", wf_name
        uv_steps = [
            step
            for job in parsed["jobs"].values()
            for step in job.get("steps", [])
            if str(step.get("uses", "")).startswith("astral-sh/setup-uv@")
        ]
        assert uv_steps, wf_name
        for step in uv_steps:
            step_with = step.get("with", {})
            assert "python-version" not in step_with, wf_name
            assert "python-version-file" not in step_with, wf_name

    dependabot = yaml.safe_load((repo_root / ".github" / "dependabot.yml").read_text())
    assert dependabot["version"] == 2
    ecosystems = {entry["package-ecosystem"] for entry in dependabot["updates"]}
    assert ecosystems == {"uv", "github-actions"}


def test_monthly_sync_summary_reports_failed_on_crashes_and_preserves_statuses(tmp_path: Path):
    repo_root = Path(__file__).resolve().parent.parent
    sync_parsed = yaml.safe_load(
        (repo_root / ".github" / "workflows" / "monthly-boundary-sync.yml").read_text()
    )
    steps = sync_parsed["jobs"]["sync"]["steps"]
    probe_step = next(s for s in steps if s.get("id") == "probe")
    rebuild_step = next(s for s in steps if s.get("id") == "rebuild")
    summary_step = next(s for s in steps if s.get("name") == "Write rich STE-80 step summary")

    assert summary_step["if"] == "always()"
    assert "STATUS=no_changes" not in probe_step["run"].split("uv run check_upstream.py")[0]
    assert 'echo "STATUS=failed" > /tmp/sync/state.env' in probe_step["run"]
    assert summary_step.get("env", {}).get("PROBE_OUTCOME") == "${{ steps.probe.outcome }}"
    assert summary_step.get("env", {}).get("REBUILD_OUTCOME") == "${{ steps.rebuild.outcome }}"
    assert rebuild_step["if"] == "steps.probe.outputs.has_changes == 'true'"
    for cmd in (
        'uv run build_grids.py --built-at "$BUILT_AT"',
        'uv run build_bridge.py --built-at "$BUILT_AT"',
        'uv run build_cartography.py --built-at "$BUILT_AT"',
    ):
        assert cmd in rebuild_step["run"]

    # Exercise the probe step's inline Python status writer directly.
    probe_py = probe_step["run"].split("<<'PY'\n", 1)[1].rsplit("\nPY", 1)[0]
    for case, payload, expected_status in (
        (
            "probe_no_changes",
            {"has_changes": False, "boundaries_changed": False, "probe_errors": []},
            "STATUS=no_changes",
        ),
        (
            "probe_has_changes",
            {"has_changes": True, "boundaries_changed": False, "probe_errors": []},
            "STATUS=failed",
        ),
    ):
        case_dir = tmp_path / case
        case_dir.mkdir(parents=True, exist_ok=True)
        (case_dir / "probe.json").write_text(json.dumps(payload))
        (case_dir / "failures.json").write_text("[]")
        (case_dir / "alert_urls.json").write_text("[]")
        (case_dir / "state.env").write_text("STATUS=failed\n")
        gh_out = case_dir / "github_output.txt"
        gh_out.write_text("")
        subprocess.run(
            [sys.executable, "-c", probe_py.replace("/tmp/sync", str(case_dir))],
            cwd=repo_root,
            env={
                **os.environ,
                "GITHUB_REPOSITORY": "charlesroper/OSGB_Grids_Plus",
                "RUN_URL": "https://example.test/runs/1",
                "GITHUB_OUTPUT": str(gh_out),
            },
            check=True,
        )
        state_lines = (case_dir / "state.env").read_text().strip().splitlines()
        assert state_lines[-1] == expected_status

    def _run_summary(
        name: str,
        *,
        probe_outcome: str,
        rebuild_outcome: str,
        state_lines: list[str] | None = None,
    ) -> str:
        run_dir = tmp_path / name
        sync_dir = run_dir / "sync"
        sync_dir.mkdir(parents=True, exist_ok=True)
        if state_lines is not None:
            (sync_dir / "state.env").write_text("\n".join(state_lines) + "\n")
        summary_file = run_dir / "summary.md"
        script = (
            summary_step["run"]
            .replace("/tmp/sync", str(sync_dir))
            .replace("${{ github.repository }}", "charlesroper/OSGB_Grids_Plus")
            .replace("uv run python", f'"{sys.executable}"')
            .replace("uv run ci_sync.py", f'"{sys.executable}" "{repo_root / "ci_sync.py"}"')
        )
        env = {
            **os.environ,
            "GITHUB_STEP_SUMMARY": str(summary_file),
            "PROBE_OUTCOME": probe_outcome,
            "REBUILD_OUTCOME": rebuild_outcome,
        }
        subprocess.run(["bash", "-c", script], cwd=repo_root, env=env, check=True)
        return summary_file.read_text()

    # Early crash before probe ran (no state.env)
    early_crash = _run_summary("early_crash", probe_outcome="skipped", rebuild_outcome="skipped")
    assert "## OSGB Grids Plus — `monthly-sync` (failed)" in early_crash
    assert "No upstream changes" not in early_crash

    # Probe crashed (check_upstream.py non-zero) after initializing state.env
    probe_crash = _run_summary(
        "probe_crash",
        probe_outcome="failure",
        rebuild_outcome="skipped",
        state_lines=["STATUS=failed"],
    )
    assert "## OSGB Grids Plus — `monthly-sync` (failed)" in probe_crash
    assert "No upstream changes" not in probe_crash

    # Rebuild/verify crashed before writing a terminal status
    rebuild_crash = _run_summary(
        "rebuild_crash",
        probe_outcome="success",
        rebuild_outcome="failure",
        state_lines=["STATUS=failed"],
    )
    assert "## OSGB Grids Plus — `monthly-sync` (failed)" in rebuild_crash
    assert "No upstream changes" not in rebuild_crash

    # Step failure overrides even if state.env held a non-failed status
    stale_status_crash = _run_summary(
        "stale_status_crash",
        probe_outcome="success",
        rebuild_outcome="failure",
        state_lines=["STATUS=no_changes"],
    )
    assert "## OSGB Grids Plus — `monthly-sync` (failed)" in stale_status_crash
    assert "No upstream changes" not in stale_status_crash

    # Successful probe with no upstream changes still reports no_changes
    no_changes = _run_summary(
        "no_changes",
        probe_outcome="success",
        rebuild_outcome="skipped",
        state_lines=["STATUS=failed", "STATUS=no_changes"],
    )
    assert "## OSGB Grids Plus — `monthly-sync` (no_changes)" in no_changes
    assert "No upstream changes detected." in no_changes

    # Existing terminal statuses stay unchanged
    partial_probe = _run_summary(
        "partial_probe",
        probe_outcome="success",
        rebuild_outcome="skipped",
        state_lines=["STATUS=failed", "STATUS=partial_failure"],
    )
    assert "## OSGB Grids Plus — `monthly-sync` (partial_failure)" in partial_probe

    no_diff = _run_summary(
        "no_diff",
        probe_outcome="success",
        rebuild_outcome="success",
        state_lines=["STATUS=failed", "VERIFY_STATUS=passed", "STATUS=no_diff"],
    )
    assert "## OSGB Grids Plus — `monthly-sync` (no_diff)" in no_diff

    pr_updated = _run_summary(
        "pr_updated",
        probe_outcome="success",
        rebuild_outcome="success",
        state_lines=[
            "STATUS=failed",
            "VERIFY_STATUS=passed",
            "PR_URL=https://github.com/charlesroper/OSGB_Grids_Plus/pull/99",
            "STATUS=pr_updated",
        ],
    )
    assert "## OSGB Grids Plus — `monthly-sync` (pr_updated)" in pr_updated
    assert "https://github.com/charlesroper/OSGB_Grids_Plus/pull/99" in pr_updated
    assert "`passed`" in pr_updated


def test_release_workflow_orders_promotion_rebuild_drift_gate_and_draft_publish():
    repo_root = Path(__file__).resolve().parent.parent
    release_yml = (repo_root / ".github" / "workflows" / "release.yml").read_text()
    parsed = yaml.safe_load(release_yml)
    assert parsed["permissions"] == {"contents": "write"}
    assert parsed["jobs"]["sync-huggingface"]["permissions"] == {"contents": "read"}
    assert "cleanup-staging" not in release_yml
    assert "ci_sync.py alert" not in release_yml
    assert "issues:" not in release_yml
    assert "git push" not in release_yml
    assert "git commit" not in release_yml
    assert "git add" not in release_yml
    assert "GITHUB_STEP_SUMMARY" in release_yml
    assert "if: always()" in release_yml

    steps = parsed["jobs"]["release"]["steps"]
    runs = [str(step.get("run", "")) for step in steps]
    names = [str(step.get("name", "")) for step in steps]

    def _find(predicate, label: str) -> int:
        found = [idx for idx, run in enumerate(runs) if predicate(run)]
        assert found, f"release.yml missing {label}"
        return found[0]

    metadata_idx = _find(
        lambda r: "manifest.json" in r and "built_at" in r and "GITHUB_OUTPUT" in r,
        "committed built_at reader",
    )
    promote_idx = _find(lambda r: "ci_sync.py promote-staging" in r, "promote-staging")
    rebuild_idx = _find(
        lambda r: "build_grids.py" in r and "build_bridge.py" in r and "--built-at" in r,
        "deterministic rebuild",
    )
    pinned_idx = _find(
        lambda r: (
            "ci_sync.py generate-metadata" in r and "--base-url" in r and "dist/release/" in r
        ),
        "pinned release metadata generation",
    )
    verify_idx = _find(
        lambda r: "verify_pipeline.py" in r and "check-release-drift" in r,
        "verification and root metadata drift check",
    )
    publish_idx = _find(lambda r: "ci_sync.py publish-release" in r, "publish-release")
    assert metadata_idx < promote_idx < rebuild_idx < pinned_idx < verify_idx < publish_idx

    metadata_run = runs[metadata_idx]
    assert 'json.load(open("manifest.json"))["built_at"]' in metadata_run
    assert "committed-manifest.json" in metadata_run
    assert "committed-datapackage.json" in metadata_run
    assert "boundaries-cache-staging" in runs[promote_idx]

    rebuild_run = runs[rebuild_idx]
    assert rebuild_run.count("--built-at") >= 2
    assert "steps.metadata.outputs.built_at" in rebuild_run

    verify_run = runs[verify_idx]
    assert verify_run.index("verify_pipeline.py") < verify_run.index("check-release-drift")
    assert "committed-manifest.json" in verify_run
    assert "committed-datapackage.json" in verify_run
    assert "--datapackage datapackage.json" in verify_run

    publish_name = names[publish_idx].lower()
    assert "draft" in publish_name
    assert "latest" in publish_name
    assert "--committed-manifest" in runs[publish_idx]
    assert "--committed-datapackage" in runs[publish_idx]
    assert "--datapackage datapackage.json" in runs[publish_idx]
    assert "gh release create" not in release_yml


def test_cli_main_dispatches_alert_has_data_diff_promote_and_publish(
    tmp_path: Path, capsys, monkeypatch
):
    m_old = tmp_path / "old_m.json"
    m_new = tmp_path / "new_m.json"
    s_old = tmp_path / "old_s.json"
    s_new = tmp_path / "new_s.json"
    m_old.write_text(json.dumps(make_manifest(boundary_sha="1111")))
    m_new.write_text(json.dumps(make_manifest(boundary_sha="1111")))
    s_old.write_text(json.dumps(make_snapshots(park_sha="aaaa")))
    s_new.write_text(json.dumps(make_snapshots(park_sha="aaaa")))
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
    fake = FakeGitHubAdapter(alert_url="https://github.com/owner/repo/issues/99")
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
            ],
            adapter=fake,
        )
        == 0
    )
    alert_calls = [kwargs for name, kwargs in fake.calls if name == "upsert_pipeline_alert"]
    assert len(alert_calls) == 1
    assert "assert 15 == 16" in alert_calls[0]["body"]
    assert "| national_park | 15 -> 16 |" in alert_calls[0]["body"]
    assert "https://github.com/owner/repo/issues/99" in capsys.readouterr().out

    manifest_path, snapshots_path, contents = setup_promotion_metadata(tmp_path)
    target_contents = dict(contents)
    target_contents["gb_12nm_subdivided.parquet"] = b"old-boundary-cache"
    for name, data in target_contents.items():
        fake.add_release_asset(
            "boundaries-cache",
            name,
            content=data,
            digest=f"sha256:{hashlib.sha256(data).hexdigest()}",
        )
    changed_bytes = contents["gb_12nm_subdivided.parquet"]
    fake.add_release_asset(
        "boundaries-cache-staging",
        "gb_12nm_subdivided.parquet",
        content=changed_bytes,
        digest=f"sha256:{hashlib.sha256(changed_bytes).hexdigest()}",
    )
    promote_out = tmp_path / "promote.json"
    assert (
        ci_sync.main(
            [
                "promote-staging",
                "--repo",
                "owner/repo",
                "--manifest",
                str(manifest_path),
                "--snapshots",
                str(snapshots_path),
                "--staging-tag",
                "boundaries-cache-staging",
                "--target-tag",
                "boundaries-cache",
                "--json-out",
                str(promote_out),
            ],
            adapter=fake,
        )
        == 0
    )
    promote_result = json.loads(promote_out.read_text())
    assert promote_result["promoted"] == ["gb_12nm_subdivided.parquet"]
    assert "boundary_sources.json" in promote_result["skipped"]
    assert promote_result["ignored"] == []
    assert [payload for name, payload in fake.calls if name == "list_release_assets"] == [
        {"release_tag": "boundaries-cache-staging"},
        {"release_tag": "boundaries-cache"},
    ]
    assert [payload for name, payload in fake.calls if name == "delete_release"] == [
        {"release_tag": "boundaries-cache-staging"}
    ]

    rel_out = tmp_path / "release.json"
    monkeypatch.setattr(
        release_packaging,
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


def test_cli_main_publish_release_forwards_prev_manifests(tmp_path: Path, monkeypatch):
    prev_m = tmp_path / "prev_manifest.json"
    prev_s = tmp_path / "prev_snapshots.json"
    committed_m = tmp_path / "committed_manifest.json"
    committed_dp = tmp_path / "committed_datapackage.json"
    prev_m.write_text("{}\n")
    prev_s.write_text("{}\n")
    committed_m.write_text("{}\n")
    committed_dp.write_text("{}\n")
    root_dp = tmp_path / "datapackage.json"
    rel_out = tmp_path / "release.json"
    seen: dict[str, Any] = {}

    def _fake_publish(**kw: Any) -> str:
        seen.update(kw)
        return "https://github.com/owner/repo/releases/tag/2026.12.4"

    monkeypatch.setattr(release_packaging, "publish_calver_release", _fake_publish)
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
            "--committed-manifest",
            str(committed_m),
            "--committed-datapackage",
            str(committed_dp),
            "--datapackage",
            str(root_dp),
            "--json-out",
            str(rel_out),
        ]
    )
    assert rc == 0
    assert seen["prev_manifest_path"] == prev_m
    assert seen["prev_snapshots_path"] == prev_s
    assert seen["committed_manifest_path"] == committed_m
    assert seen["committed_datapackage_path"] == committed_dp
    assert seen["datapackage_path"] == root_dp


def test_cli_main_dispatches_check_release_drift(tmp_path: Path):
    dist_dir, manifest_path, snapshots_path, committed_manifest, committed_dp = setup_drift_fixture(
        tmp_path
    )
    args = [
        "check-release-drift",
        "--committed-manifest",
        str(committed_manifest),
        "--committed-datapackage",
        str(committed_dp),
        "--manifest",
        str(manifest_path),
        "--snapshots",
        str(snapshots_path),
        "--dist-dir",
        str(dist_dir),
        "--datapackage",
        str(tmp_path / "datapackage.json"),
    ]
    assert ci_sync.main(args) == 0

    (dist_dir / "bng_grid_1km.parquet").write_bytes(b"drifted")
    with pytest.raises(RuntimeError, match="core asset bng_grid_1km.parquet"):
        ci_sync.main(args)


def test_cli_main_dispatches_generate_metadata(tmp_path: Path, monkeypatch):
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
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(make_manifest()))
    snapshots_path = tmp_path / "enrichment_snapshots.json"
    snapshots_path.write_text(json.dumps(make_snapshots()) + "\n")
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
    assert f"{sha256_file(dp_out)}  datapackage.json" in sums_out.read_text()

    # publish_calver_release reuses pre-generated datapackage.json and SHA256SUMS
    dp_out.write_text(dp_out.read_text().replace("2026.12", "2026.12-pinned"))
    assert "2026.12-pinned" in dp_out.read_text()
    called: list[str] = []
    monkeypatch.setattr(
        release_packaging,
        "generate_metadata",
        lambda **_kw: called.append("regen"),
    )
    fake = FakeGitHubAdapter(release_url="https://github.com/owner/repo/releases/tag/2026.12.3")
    release_packaging.publish_calver_release(
        tag="2026.12.3",
        repo="owner/repo",
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        datapackage_path=dp_out,
        sha256sums_path=sums_out,
        adapter=fake,
    )
    assert called == []


def test_cli_main_publish_release_dry_run(tmp_path: Path, monkeypatch, capsys):
    setup_release_fixture(tmp_path)
    prev_m = tmp_path / "prev_manifest.json"
    prev_s = tmp_path / "prev_snapshots.json"
    prev_m.write_text(json.dumps(make_manifest(tile_100_rows=60)))
    prev_s.write_text(json.dumps(make_snapshots(park_entities=15, park_sha="aaaa00001111")))
    rel_out = tmp_path / "release.json"
    forbid_side_effects(monkeypatch)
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


def test_cli_main_dispatches_sync_huggingface(tmp_path: Path, capsys, monkeypatch):
    dist_dir = tmp_path / "dist"
    manifest_path = tmp_path / "manifest.json"
    snapshots_path = tmp_path / "enrichment_snapshots.json"
    datapackage_path = tmp_path / "datapackage.json"
    sha256sums_path = dist_dir / "SHA256SUMS"
    notice_path = tmp_path / "NOTICE"
    licences_dir = tmp_path / "LICENSES"
    json_out = tmp_path / "hf_sync.json"
    seen: dict[str, Any] = {}

    def _fake_sync(**kw: Any) -> dict[str, Any]:
        seen.update(kw)
        return {"status": "synced", "tag": kw["tag"], "repos": {}}

    monkeypatch.setattr(hf_mirror, "sync_huggingface_mirror", _fake_sync)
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
            str(dist_dir),
            "--manifest",
            str(manifest_path),
            "--snapshots",
            str(snapshots_path),
            "--datapackage",
            str(datapackage_path),
            "--sha256sums",
            str(sha256sums_path),
            "--notice",
            str(notice_path),
            "--licences-dir",
            str(licences_dir),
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
        "dist_dir": dist_dir,
        "manifest_path": manifest_path,
        "snapshots_path": snapshots_path,
        "datapackage_path": datapackage_path,
        "sha256sums_path": sha256sums_path,
        "notice_path": notice_path,
        "licences_dir": licences_dir,
    }
    assert json.loads(json_out.read_text())["tag"] == "2026.12.5"
    assert '"status": "synced"' in capsys.readouterr().out


def test_cli_main_generate_metadata_supports_pinned_base_url(tmp_path: Path):
    dist_dir, manifest_path, snapshots_path, root_dp, root_sums = setup_release_fixture(tmp_path)
    root_dp_bytes = root_dp.read_bytes()
    release_dp = tmp_path / "release" / "datapackage.json"
    release_sums = tmp_path / "release" / "SHA256SUMS"
    pinned_base = "https://github.com/owner/repo/releases/download/2026.12.5"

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
            str(release_dp),
            "--sha256sums-out",
            str(release_sums),
            "--repo",
            "owner/repo",
            "--base-url",
            pinned_base,
        ]
    )

    assert rc == 0
    assert root_dp.read_bytes() == root_dp_bytes
    dp = json.loads(release_dp.read_text())
    assert all(r["path"].startswith(f"{pinned_base}/") for r in dp["resources"])
    sums = {
        name: digest
        for line in release_sums.read_text().splitlines()
        if line.strip()
        for digest, name in [line.split("  ", 1)]
    }
    assert sums["datapackage.json"] == sha256_file(release_dp)
    assert sums["datapackage.json"] != sha256_file(root_dp)
    assert root_sums.exists()


def _extract_inline_py(run_script: str, marker: str) -> str:
    lines = run_script.splitlines()
    for idx, line in enumerate(lines):
        if "<<'PY'" in line or '<<"PY"' in line:
            body: list[str] = []
            cursor = idx + 1
            while cursor < len(lines) and lines[cursor].strip() != "PY":
                body.append(lines[cursor])
                cursor += 1
            block = "\n".join(body)
            if marker in block:
                import textwrap

                return textwrap.dedent(block)
    raise AssertionError(f"Missing inline Python block containing {marker!r}")


def test_release_and_sync_workflows_hydrate_intact_snapshots_from_boundaries_cache(tmp_path: Path):
    import http.server
    import threading

    import verify_pipeline
    from pipeline_common import WorkspacePaths

    repo_root = Path(__file__).resolve().parent.parent
    release_parsed = yaml.safe_load(
        (repo_root / ".github" / "workflows" / "release.yml").read_text()
    )
    sync_parsed = yaml.safe_load(
        (repo_root / ".github" / "workflows" / "monthly-boundary-sync.yml").read_text()
    )

    rel_rebuild = next(
        s["run"] for s in release_parsed["jobs"]["release"]["steps"] if s.get("id") == "rebuild"
    )
    assert "ensure_intact_snapshot" in rel_rebuild
    assert rel_rebuild.index("build_bridge.py") < rel_rebuild.index("ensure_intact_snapshot")

    sync_rebuild = next(
        s["run"] for s in sync_parsed["jobs"]["sync"]["steps"] if s.get("id") == "rebuild"
    )
    assert "ensure_intact_snapshot" in sync_rebuild
    assert (
        sync_rebuild.index("build_bridge.py")
        < sync_rebuild.index("ensure_intact_snapshot")
        < sync_rebuild.index("build_cartography.py")
        < sync_rebuild.index("verify_pipeline.py")
    )

    rel_py = _extract_inline_py(rel_rebuild, "ensure_intact_snapshot")
    sync_py = _extract_inline_py(sync_rebuild, "ensure_intact_snapshot")

    con = verify_pipeline.open_duckdb()
    try:
        for label, script_py in (("release", rel_py), ("monthly_sync", sync_py)):
            case_dir = tmp_path / label
            cache_dir = case_dir / "data" / "cache" / "enrichments"
            cache_dir.mkdir(parents=True)
            assets_dir = case_dir / "boundaries_cache_assets"
            assets_dir.mkdir(parents=True)

            country_sub = cache_dir / "country_subdivided.parquet"
            vc_sub = cache_dir / "vice_county_subdivided.parquet"
            vc_intact = cache_dir / "vice_county.parquet"
            country_asset = assets_dir / "country.parquet"
            for pq_path, code, name in (
                (country_sub, "E92000001", "England"),
                (vc_sub, "1", "West Cornwall"),
                (vc_intact, "1", "West Cornwall"),
                (country_asset, "E92000001", "England"),
            ):
                con.execute(f"""
                    COPY (
                        SELECT '{code}' AS entity_code, '{name}' AS entity_name,
                               ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geom
                    ) TO '{pq_path}' (FORMAT PARQUET)
                """)

            (case_dir / "enrichments.toml").write_text(
                """
[[enrichments]]
domain = "country"
name = "GB Countries"
source_type = "featureserver"
source = "https://invalid.uk.agency.test/country/FeatureServer/0/query"
raw_parquet = "data/raw/country.parquet"
cache_parquet = "data/cache/enrichments/country_subdivided.parquet"
code_column = "entity_code"
name_column = "entity_name"

[[enrichments]]
domain = "vice_county"
name = "Vice Counties"
source_type = "shapefile"
source = "https://invalid.uk.agency.test/vice_county.shp"
raw_parquet = "data/raw/vice_county.parquet"
cache_parquet = "data/cache/enrichments/vice_county_subdivided.parquet"
code_column = "entity_code"
name_column = "entity_name"
licence = "GPL-3.0"
""".strip()
                + "\n"
            )
            (case_dir / "enrichment_snapshots.json").write_text(
                json.dumps(
                    {
                        "schema_version": "1.0",
                        "domains": {
                            "country": {
                                "sources": [{"source": "https://invalid.uk.agency.test/country"}],
                                "subdivided": {
                                    "filename": "country_subdivided.parquet",
                                    "path": "data/cache/enrichments/country_subdivided.parquet",
                                    "sha256": sha256_file(country_sub),
                                },
                                "intact": {
                                    "filename": "country.parquet",
                                    "path": "data/cache/enrichments/country.parquet",
                                    "sha256": sha256_file(country_asset),
                                },
                            },
                            "vice_county": {
                                "sources": [
                                    {"source": "https://invalid.uk.agency.test/vice_county"}
                                ],
                                "subdivided": {
                                    "filename": "vice_county_subdivided.parquet",
                                    "path": "data/cache/enrichments/vice_county_subdivided.parquet",
                                    "sha256": sha256_file(vc_sub),
                                },
                                "intact": {
                                    "filename": "vice_county.parquet",
                                    "path": "data/cache/enrichments/vice_county.parquet",
                                    "sha256": sha256_file(vc_intact),
                                },
                            },
                        },
                    }
                )
            )

            requested_paths: list[str] = []

            class _Handler(http.server.SimpleHTTPRequestHandler):
                def __init__(self, *args: Any, **kwargs: Any) -> None:
                    super().__init__(*args, directory=str(assets_dir), **kwargs)

                def do_GET(self) -> None:
                    requested_paths.append(self.path)
                    super().do_GET()

                def log_message(self, format: str, *args: Any) -> None:
                    return

            server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base_url = f"http://127.0.0.1:{server.server_address[1]}"
                env = {**os.environ, "PYTHONPATH": str(repo_root)}
                subprocess.run(
                    [sys.executable, "-c", script_py, base_url],
                    cwd=case_dir,
                    env=env,
                    check=True,
                )
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=5)

            assert requested_paths == ["/country.parquet"]
            hydrated_country = cache_dir / "country.parquet"
            assert hydrated_country.exists()
            assert sha256_file(hydrated_country) == sha256_file(country_asset)
            verify_pipeline.check_boundary_snapshots(
                con, ["country", "vice_county"], workspace=WorkspacePaths(case_dir)
            )
    finally:
        con.close()
