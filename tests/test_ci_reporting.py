"""Unit tests for CI Reporting renderers and data-diff helpers."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import ci_helpers.ci_reporting as ci_reporting
from tests.ci_fixtures import make_manifest, make_snapshots


def test_render_data_diff_and_pr_body_ste80_clarity():
    old_m = make_manifest(tile_100_rows=60, bridge_country_rows=320000, grid_100_sha="22222222bbbb")
    new_m = make_manifest(tile_100_rows=61, bridge_country_rows=320150, grid_100_sha="ffff99990000")
    old_m["outputs"]["bng_admin_bridge_vice_county"] = {"rows": 10, "sha256": "aaaa"}
    new_m["outputs"]["bng_admin_bridge_vice_county"] = {"rows": 12, "sha256": "bbbb"}
    old_m["outputs"]["bng_entities"] = {"rows": 1057, "sha256": "cccc"}
    new_m["outputs"]["bng_entities"] = {"rows": 1058, "sha256": "dddd"}
    old_m["outputs"]["osgb_vice_counties_gpkg"] = {"sha256": "eeee"}
    new_m["outputs"]["osgb_vice_counties_gpkg"] = {"sha256": "ffff"}
    old_s = make_snapshots(park_entities=15, park_sha="aaaa00001111")
    new_s = make_snapshots(park_entities=16, park_sha="bbbb99998888")

    diff_md = ci_reporting.render_data_diff_markdown(old_m, new_m, old_s, new_s)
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

    body = ci_reporting.render_pr_body(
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
        "--release-base-url https://github.com/charlesroper/OSGB_Grids_Plus/releases/download/boundaries-cache"
        in body
    )
    assert (
        "https://github.com/charlesroper/OSGB_Grids_Plus/releases/download/boundaries-cache-staging/national_park_subdivided.parquet"
        in body
    )
    assert "itl1" in body
    assert "pipeline-alert" in body
    assert "YYYY.0M.MICRO" in body


def test_term_key_markdown_uses_canonical_grid_tile_wording_and_catalogue_resolutions(monkeypatch):
    key = ci_reporting.term_key_markdown()
    assert "**Grid Tile**: One equal-area unit of the British National Grid (BNG)" in key
    assert "square" not in key.lower()
    assert (
        "at one of its standard resolutions "
        "(`100km`, `50km`, `20km`, `10km`, `5km`, `2km` or `1km`)."
    ) in key

    monkeypatch.setattr(
        ci_reporting,
        "GRID_RESOLUTIONS",
        (
            SimpleNamespace(label="alpha"),
            SimpleNamespace(label="beta"),
            SimpleNamespace(label="gamma"),
        ),
    )
    assert "(`alpha`, `beta` or `gamma`)." in ci_reporting.term_key_markdown()


def test_render_step_summary_handles_no_change_and_release_modes():
    no_change = ci_reporting.render_step_summary(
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

    rel_summary = ci_reporting.render_step_summary(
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


def test_has_meaningful_data_diff_and_fetch_boundaries_alert_command():
    m_old = make_manifest(boundary_sha="1111")
    m_same_hash = make_manifest(boundary_sha="1111")
    m_same_hash["built_at"] = "2027-01-01T00:00:00+00:00"
    s_old = make_snapshots(park_sha="aaaa")
    s_same_hash = make_snapshots(park_sha="aaaa")
    s_same_hash["domains"]["national_park"]["fetched_at"] = "2027-01-01T00:00:00+00:00"
    assert ci_reporting.has_meaningful_data_diff(m_old, m_same_hash, s_old, s_same_hash) is False

    s_new = make_snapshots(park_sha="bbbb")
    assert ci_reporting.has_meaningful_data_diff(m_old, m_same_hash, s_old, s_new) is True

    alert_md = ci_reporting.render_alert_body(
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


def test_render_pr_body_reviewer_commands_unconditional_boundary_cache_download():
    repo = "charlesroper/OSGB_Grids_Plus"
    prod_base = f"https://github.com/{repo}/releases/download/boundaries-cache"
    staging_base = f"https://github.com/{repo}/releases/download/boundaries-cache-staging"
    old_s = make_snapshots(park_sha="aaaa00001111")
    new_s = make_snapshots(park_sha="bbbb99998888")

    # Domain-only sync: boundary cache unchanged -> unconditional download from boundaries-cache,
    # changed Domain snapshots from staging, and unchanged Domains hydrated from boundaries-cache.
    old_m = make_manifest(boundary_sha="11111111aaaa")
    new_m_same = make_manifest(boundary_sha="11111111aaaa")
    body_unchanged = ci_reporting.render_pr_body(old_m, new_m_same, old_s, new_s, repo=repo)
    option2_unchanged = body_unchanged.split("### Option 2:", 1)[1].split("### Option 3:", 1)[0]
    assert "If `gb_12nm_subdivided.parquet` changed" not in option2_unchanged
    mkdir_with_enrich_cmd = "mkdir -p data/cache data/cache/enrichments"
    prod_pq_cmd = (
        f"curl -fsSL -o data/cache/gb_12nm_subdivided.parquet "
        f"{prod_base}/gb_12nm_subdivided.parquet"
    )
    prod_meta_cmd = (
        f"curl -fsSL -o data/cache/boundary_sources.json {prod_base}/boundary_sources.json"
    )
    staged_park_intact_cmd = (
        f"curl -fsSL -o data/cache/enrichments/national_park.parquet "
        f"{staging_base}/national_park.parquet"
    )
    staged_park_sub_cmd = (
        f"curl -fsSL -o data/cache/enrichments/national_park_subdivided.parquet "
        f"{staging_base}/national_park_subdivided.parquet"
    )
    build_grids_cmd = "uv run build_grids.py"
    build_bridge_cmd = f"uv run build_bridge.py --release-base-url {prod_base}"
    hydrate_intact_cmd = (
        f'BoundarySnapshotStore(release_base_url="{prod_base}").hydrate_intact_snapshots()'
    )
    gen_meta_cmd = f"uv run ci_sync.py generate-metadata --repo {repo}"
    verify_cmd = "uv run verify_pipeline.py"

    assert mkdir_with_enrich_cmd in option2_unchanged
    assert prod_pq_cmd in option2_unchanged
    assert prod_meta_cmd in option2_unchanged
    assert staged_park_intact_cmd in option2_unchanged
    assert staged_park_sub_cmd in option2_unchanged
    assert f"{staging_base}/gb_12nm_subdivided.parquet" not in option2_unchanged
    assert f"{staging_base}/country_subdivided.parquet" not in option2_unchanged
    assert f"--release-base-url {staging_base}" not in option2_unchanged
    assert build_bridge_cmd in option2_unchanged
    assert hydrate_intact_cmd in option2_unchanged
    assert gen_meta_cmd in option2_unchanged
    assert (
        option2_unchanged.index(mkdir_with_enrich_cmd)
        < option2_unchanged.index(prod_pq_cmd)
        < option2_unchanged.index(prod_meta_cmd)
        < option2_unchanged.index(staged_park_intact_cmd)
        < option2_unchanged.index(staged_park_sub_cmd)
        < option2_unchanged.index(build_grids_cmd)
        < option2_unchanged.index(build_bridge_cmd)
        < option2_unchanged.index(hydrate_intact_cmd)
        < option2_unchanged.index(gen_meta_cmd)
        < option2_unchanged.index(verify_cmd)
    )

    # Boundary-only sync: boundary cache changed, no Domain snapshots changed.
    new_m_changed = make_manifest(boundary_sha="99999999zzzz")
    body_changed = ci_reporting.render_pr_body(old_m, new_m_changed, old_s, old_s, repo=repo)
    assert "If `gb_12nm_subdivided.parquet` changed" not in body_changed
    mkdir_cache_cmd = "mkdir -p data/cache\n"
    staging_pq_cmd = (
        f"curl -fsSL -o data/cache/gb_12nm_subdivided.parquet "
        f"{staging_base}/gb_12nm_subdivided.parquet"
    )
    staging_meta_cmd = (
        f"curl -fsSL -o data/cache/boundary_sources.json {staging_base}/boundary_sources.json"
    )
    assert mkdir_cache_cmd in body_changed
    assert staging_pq_cmd in body_changed
    assert staging_meta_cmd in body_changed
    assert f"{prod_base}/gb_12nm_subdivided.parquet" not in body_changed
    assert staged_park_sub_cmd not in body_changed
    assert (
        body_changed.index(mkdir_cache_cmd)
        < body_changed.index(staging_pq_cmd)
        < body_changed.index(staging_meta_cmd)
        < body_changed.index(build_grids_cmd)
    )

    # Boundary source metadata changed -> also downloads boundary cache from staging.
    new_m_meta_changed = make_manifest(boundary_sha="11111111aaaa")
    new_m_meta_changed["boundary_cache"]["boundary_sources_sha256"] = "eeee99990000"
    body_meta_changed = ci_reporting.render_pr_body(
        old_m, new_m_meta_changed, old_s, new_s, repo=repo
    )
    assert staging_pq_cmd in body_meta_changed
    assert staging_meta_cmd in body_meta_changed
    assert staged_park_sub_cmd in body_meta_changed
