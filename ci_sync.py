#!/usr/bin/env -S uv run
"""CI helpers for STE-80 PR/alert/summary generation, staging promotion, and CalVer releases."""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Literal

from fetch_enrichments import publish_release_assets
from pipeline_common import (
    DATASET_CRS,
    DEFAULT_DATA_LICENCE,
    DEFAULT_HF_REPO,
    DEFAULT_HF_VICE_COUNTY_REPO,
    DEFAULT_REPO,
    GRID_LAYER_ORDER,
    LICENCE_DEFS,
    RELEASE_TAG,
    VICE_COUNTY_BRIDGE_ASSET_NAME,
    VICE_COUNTY_GPKG_ASSET_NAME,
    VICE_COUNTY_LICENCE,
    atomic_write_text,
    collect_upstream_sources,
    core_release_assets,
    dataset_version,
    sha256_file,
)
from pipeline_common import fmt_bytes as _fmt_bytes
from pipeline_common import fmt_int as _fmt_int

HF_PERMISSIVE_PARQUETS = (
    "bng_admin_bridge.parquet",
    "bng_entities.parquet",
    *(f"{layer}.parquet" for layer in GRID_LAYER_ORDER),
)
HF_VICE_COUNTY_PARQUETS = ("bng_admin_bridge_vice_county.parquet",)
HF_PERMISSIVE_LICENCES = (f"{DEFAULT_DATA_LICENCE}.txt", "OGL-UK-3.0.txt")
HF_VICE_COUNTY_LICENCES = (f"{VICE_COUNTY_LICENCE}.txt",)

GRID_SCHEMA_FIELDS: list[dict[str, Any]] = [
    {
        "name": "bng_ref",
        "type": "string",
        "description": "Canonical unspaced British National Grid reference.",
    },
    {
        "name": "tile_100km",
        "type": "string",
        "description": "Parent 100km Grid Tile prefix.",
    },
    {
        "name": "tile_10km",
        "type": "string",
        "description": "Parent 10km hectad (null coarser than 10km).",
    },
    {
        "name": "england",
        "type": "boolean",
        "description": "Overlaps England 12NM extent by >= 1.0 m^2.",
    },
    {
        "name": "wales",
        "type": "boolean",
        "description": "Overlaps Wales 12NM extent by >= 1.0 m^2.",
    },
    {
        "name": "scotland",
        "type": "boolean",
        "description": "Overlaps Scotland 12NM extent by >= 1.0 m^2.",
    },
    {
        "name": "geometry",
        "type": "any",
        "description": "Grid Tile geometry in EPSG:27700 (OSGB36 / British National Grid).",
    },
]

BRIDGE_SCHEMA_FIELDS: list[dict[str, Any]] = [
    {
        "name": "bng_ref",
        "type": "string",
        "description": "Grid reference matching a Grid Tile at resolution.",
    },
    {
        "name": "resolution",
        "type": "string",
        "description": "Lowercase tile resolution ('100km'..'1km').",
    },
    {"name": "domain", "type": "string", "description": "Boundary Domain key."},
    {"name": "entity_code", "type": "string", "description": "Official identifier for the Entity."},
    {"name": "entity_name", "type": "string", "description": "Official name of the Entity."},
    {
        "name": "intersection_area_m2",
        "type": "number",
        "description": "Overlap area in square metres (>= 1.0).",
    },
    {
        "name": "coverage_pct",
        "type": "number",
        "description": "Overlap area as percentage of tile area.",
    },
]

ENTITIES_SCHEMA_FIELDS: list[dict[str, Any]] = [
    {"name": "domain", "type": "string", "description": "Boundary Domain key."},
    {"name": "entity_code", "type": "string", "description": "Official identifier for the Entity."},
    {"name": "entity_name", "type": "string", "description": "Official name of the Entity."},
    {
        "name": "licence",
        "type": "string",
        "description": "SPDX licence identifier for this Entity's source data.",
    },
    {
        "name": "target_bridge_file",
        "type": "string",
        "description": "Bridge Parquet asset containing rows for this Entity.",
    },
]


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def term_key_markdown(repo: str = DEFAULT_REPO) -> str:
    """Return the inline STE-80 glossary key for project domain terms."""
    base = f"https://github.com/{repo}/blob/main"
    return "\n".join(
        [
            "### Term Key",
            "",
            "- **Domain**: One administrative dataset group in `enrichments.toml` (for example `country` or `national_park`).",
            "- **Entity**: One named area inside a Domain (for example `Wales` or `Eryri`).",
            "- **Boundary Snapshot**: The saved GeoParquet file for a Domain in `boundaries-cache` or `boundaries-cache-staging`.",
            "- **Administrative Bridge**: The `bng_admin_bridge` table that links each Grid Tile to intersecting Entities.",
            "- **Grid Tile**: One British National Grid square (`100km`, `50km`, `20km`, `10km`, `5km`, `2km`, or `1km`).",
            "",
            f"For full definitions and procedures, read [`GLOSSARY.md`]({base}/GLOSSARY.md) and [`docs/RUNBOOK.md`]({base}/docs/RUNBOOK.md).",
        ]
    )


def _fmt_sha_change(old_sha: str | None, new_sha: str | None) -> str:
    old_short = old_sha[:8] if old_sha else "—"
    new_short = new_sha[:8] if new_sha else "—"
    if old_sha and new_sha and old_sha == new_sha:
        return f"`{new_short}` (unchanged)"
    return f"`{old_short} -> {new_short}`"


def _format_failure_lines(failures: list[dict[str, str]]) -> list[str]:
    return [
        f"- `{item.get('domain', 'unknown')}` (`{item.get('stage', 'unknown')}`): "
        f"`{item.get('error', 'unknown error')}`"
        for item in failures
    ]


def has_meaningful_data_diff(
    old_manifest: dict[str, Any],
    new_manifest: dict[str, Any],
    old_snapshots: dict[str, Any],
    new_snapshots: dict[str, Any],
) -> bool:
    """Return True if boundary cache or any Domain snapshot SHA-256 changed."""
    if old_manifest.get("boundary_cache", {}).get("sha256") != new_manifest.get(
        "boundary_cache", {}
    ).get("sha256"):
        return True
    old_domains = old_snapshots.get("domains", {})
    new_domains = new_snapshots.get("domains", {})
    if set(old_domains) != set(new_domains):
        return True
    for domain in old_domains:
        if old_domains[domain].get("intact", {}).get("sha256") != new_domains[domain].get(
            "intact", {}
        ).get("sha256"):
            return True
        if old_domains[domain].get("subdivided", {}).get("sha256") != new_domains[domain].get(
            "subdivided", {}
        ).get("sha256"):
            return True
    return False


def render_data_diff_markdown(
    old_manifest: dict[str, Any],
    new_manifest: dict[str, Any],
    old_snapshots: dict[str, Any],
    new_snapshots: dict[str, Any],
) -> str:
    """Render Markdown diff tables for Domains, Grid Tiles, and boundary cache hashes."""
    old_snap_domains = old_snapshots.get("domains", {})
    new_snap_domains = new_snapshots.get("domains", {})
    old_man_domains = old_manifest.get("enrichments", {}).get("domains", {})
    new_man_domains = new_manifest.get("enrichments", {}).get("domains", {})

    domain_names = sorted(
        set(old_snap_domains) | set(new_snap_domains) | set(old_man_domains) | set(new_man_domains)
    )

    lines = [
        "### Data Diff Summary",
        "",
        "#### Boundary Cache",
        "",
    ]
    old_bc = old_manifest.get("boundary_cache", {})
    new_bc = new_manifest.get("boundary_cache", {})
    lines.append(
        "- `gb_12nm_subdivided.parquet` SHA-256: "
        f"{_fmt_sha_change(old_bc.get('sha256'), new_bc.get('sha256'))} "
        f"(fragments: {_fmt_int(old_bc.get('subdivided_fragments'))} -> "
        f"{_fmt_int(new_bc.get('subdivided_fragments'))})"
    )

    lines.extend(
        [
            "",
            "#### Enrichment Domains",
            "",
            "| Domain | Entities (Old -> New) | Bridge Rows (Old -> New) | Boundary Snapshot SHA-256 |",
            "| --- | ---: | ---: | --- |",
        ]
    )
    for domain in domain_names:
        old_ent = old_snap_domains.get(domain, {}).get("entity_count")
        new_ent = new_snap_domains.get(domain, {}).get("entity_count")
        old_rows = old_man_domains.get(domain, {}).get("bridge_rows")
        new_rows = new_man_domains.get(domain, {}).get("bridge_rows")
        old_sha = old_snap_domains.get(domain, {}).get("subdivided", {}).get("sha256")
        new_sha = new_snap_domains.get(domain, {}).get("subdivided", {}).get("sha256")
        lines.append(
            f"| `{domain}` | {_fmt_int(old_ent)} -> {_fmt_int(new_ent)} | "
            f"{_fmt_int(old_rows)} -> {_fmt_int(new_rows)} | {_fmt_sha_change(old_sha, new_sha)} |"
        )

    lines.extend(
        [
            "",
            "#### Grid Layers",
            "",
            "| Layer | Grid Tiles (Old -> New) | Output SHA-256 |",
            "| --- | ---: | --- |",
        ]
    )
    old_outputs = old_manifest.get("outputs", {})
    new_outputs = new_manifest.get("outputs", {})
    for layer in GRID_LAYER_ORDER:
        old_rows = old_outputs.get(layer, {}).get("rows")
        new_rows = new_outputs.get(layer, {}).get("rows")
        old_sha = old_outputs.get(layer, {}).get("sha256")
        new_sha = new_outputs.get(layer, {}).get("sha256")
        lines.append(
            f"| `{layer}` | {_fmt_int(old_rows)} -> {_fmt_int(new_rows)} | "
            f"{_fmt_sha_change(old_sha, new_sha)} |"
        )

    for output_name in (
        "bng_admin_bridge",
        "bng_admin_bridge_vice_county",
        "bng_entities",
        "osgb_grids_gpkg",
        "osgb_vice_counties_gpkg",
    ):
        old_output = old_outputs.get(output_name, {})
        new_output = new_outputs.get(output_name, {})
        lines.append(
            f"| `{output_name}` | {_fmt_int(old_output.get('rows'))} -> "
            f"{_fmt_int(new_output.get('rows'))} | "
            f"{_fmt_sha_change(old_output.get('sha256'), new_output.get('sha256'))} |"
        )
    return "\n".join(lines)


def render_pr_body(
    old_manifest: dict[str, Any],
    new_manifest: dict[str, Any],
    old_snapshots: dict[str, Any],
    new_snapshots: dict[str, Any],
    *,
    probe_report: dict[str, Any] | None = None,
    failures: list[dict[str, str]] | None = None,
    repo: str = DEFAULT_REPO,
    branch: str = "sync/monthly-boundaries",
    staging_tag: str = "boundaries-cache-staging",
) -> str:
    """Render the STE-80 pull request body with data diff and copy-paste reviewer actions."""
    staging_base = f"https://github.com/{repo}/releases/download/{staging_tag}"
    lines = [
        "## Monthly Boundary Sync",
        "",
        "This pull request updates boundary metadata in `manifest.json`, `enrichment_snapshots.json`, `datapackage.json`, and `docs/assets/*.svg`.",
        f"New **Boundary Snapshot** files are stored in the `{staging_tag}` pre-release.",
        "The production `boundaries-cache` release and `main` branch stay unchanged until you merge.",
        "",
    ]

    if probe_report:
        changed_domains = probe_report.get("changed_domains") or []
        boundaries_changed = bool(probe_report.get("boundaries_changed"))
        lines.append(f"- Core 12NM boundaries updated: `{'yes' if boundaries_changed else 'no'}`")
        changed_label = ", ".join(f"`{d}`" for d in changed_domains) if changed_domains else "none"
        lines.append(f"- Probed Domains with updates: {changed_label}")
        lines.append("")

    if failures:
        lines.extend(
            [
                "> [!WARNING]",
                "> One or more upstream sources failed during this run.",
                "> The pipeline kept the previous valid **Boundary Snapshot** for each failed **Domain** and opened a `pipeline-alert` issue.",
                "",
                *_format_failure_lines(failures),
                "",
            ]
        )

    lines.append(
        render_data_diff_markdown(old_manifest, new_manifest, old_snapshots, new_snapshots)
    )
    lines.extend(
        [
            "",
            "## Reviewer Guide",
            "",
            "Choose one option below.",
            "",
            "### Option 1: Merge this pull request",
            "",
            "Run this command or click **Merge pull request** on GitHub:",
            "",
            "```bash",
            f"gh pr merge {branch} --merge --repo {repo}",
            "```",
            "",
            "When this pull request merges into `main`, `.github/workflows/release.yml` runs these steps automatically:",
            "",
            f"1. Copy updated **Boundary Snapshot** files from `{staging_tag}` to `boundaries-cache`.",
            "2. Rebuild all dataset files from saved files in `boundaries-cache`, without calls to external UK agency servers.",
            "3. Run `uv run verify_pipeline.py` on every dataset file.",
            "4. Publish a new bare CalVer (`YYYY.0M.MICRO`) GitHub Release marked `Latest`.",
            "",
            "### Option 2: Test locally before merge",
            "",
            "Run these commands in order from a clean clone to test the staged **Boundary Snapshot** files locally:",
            "",
            "1. Fetch and check out the pull request branch:",
            "   ```bash",
            f"   git fetch origin {branch}",
            f"   git checkout {branch}",
            "   uv sync",
            "   ```",
            "2. If `gb_12nm_subdivided.parquet` changed, download the staged boundary cache and metadata:",
            "   ```bash",
            f"   curl -fsSL -o data/cache/gb_12nm_subdivided.parquet {staging_base}/gb_12nm_subdivided.parquet",
            f"   curl -fsSL -o data/cache/boundary_sources.json {staging_base}/boundary_sources.json",
            "   ```",
            "3. Rebuild grid layers, build the **Administrative Bridge** from the staged release, and verify:",
            "   ```bash",
            "   uv run build_grids.py",
            f"   uv run build_bridge.py --release-base-url {staging_base}",
            "   uv run verify_pipeline.py",
            "   ```",
            "",
            "### Option 3: Close without merge",
            "",
            "Close this pull request on GitHub or run:",
            "",
            "```bash",
            f"gh pr close {branch} --repo {repo}",
            "```",
            "",
            f"If you close this pull request, `main` and `boundaries-cache` stay unchanged, and the next sync overwrites `{staging_tag}`.",
            "",
            term_key_markdown(repo),
        ]
    )
    return "\n".join(lines) + "\n"


def render_alert_body(
    *,
    alert_key: str,
    title: str,
    stage: str,
    error: str,
    domain: str | None = None,
    run_url: str = "",
    diff_text: str = "",
    repo: str = DEFAULT_REPO,
) -> str:
    """Render an STE-80 diagnostic body for a deduplicated pipeline-alert issue."""
    marker = f"<!-- pipeline-alert-key: {alert_key} -->"
    lines = [
        marker,
        "",
        f"## {title}",
        "",
        f"- **Alert key**: `{alert_key}`",
        f"- **Stage**: `{stage}`",
    ]
    if domain:
        lines.append(f"- **Domain**: `{domain}`")
    if run_url:
        lines.append(f"- **Workflow run**: {run_url}")

    lines.extend(["", "### Impact", ""])
    if stage == "verify_pipeline":
        lines.extend(
            [
                "Pull request creation stopped because `verify_pipeline.py` failed.",
                "The `main` branch and `boundaries-cache` stayed unchanged.",
            ]
        )
    else:
        lines.extend(
            [
                "The pipeline kept the previous valid **Boundary Snapshot** on `boundaries-cache`.",
                "Other healthy **Domains** continue to update without interruption.",
            ]
        )

    lines.extend(["", "### Error Output", "", "```text", error.strip(), "```"])
    if diff_text.strip():
        lines.extend(["", "### Verification Diff", "", "```text", diff_text.strip(), "```"])

    lines.extend(["", "### Operator Actions", ""])
    if stage == "verify_pipeline":
        lines.extend(
            [
                "1. Inspect the error output and verification diff above to find changed **Entity** counts or invariant rules.",
                "2. If the upstream UK change is intentional, update `DOMAIN_INVARIANTS` in `verify_pipeline.py`.",
                "3. Re-run `Monthly Boundary Sync` via `workflow_dispatch`.",
            ]
        )
    elif stage == "fetch_boundaries":
        lines.extend(
            [
                "1. Check the external OS or marine endpoint log in the workflow run.",
                "2. Run a manual refresh after the endpoint recovers: `uv run fetch_boundaries.py --force --publish`.",
                "3. Close this issue once the next run succeeds.",
            ]
        )
    else:
        lines.extend(
            [
                "1. Check the external endpoint status or network log in the workflow run.",
                f"2. Run a manual refresh after the endpoint recovers: `uv run fetch_enrichments.py --domain {domain or 'country'} --force --publish`.",
                "3. Close this issue once the next run succeeds.",
            ]
        )

    lines.extend(["", term_key_markdown(repo)])
    return "\n".join(lines) + "\n"


def upsert_pipeline_alert(
    *,
    repo: str,
    alert_key: str,
    title: str,
    body: str,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> str:
    """Create or comment on a matching open pipeline-alert issue by alert_key."""
    runner = subprocess.run if run_cmd is None else run_cmd
    label_res = runner(
        ["gh", "label", "list", "--repo", repo, "--search", "pipeline-alert", "--json", "name"],
        check=True,
        capture_output=True,
        text=True,
    )
    labels = json.loads(label_res.stdout or "[]")
    if not any(item.get("name") == "pipeline-alert" for item in labels):
        runner(
            [
                "gh",
                "label",
                "create",
                "pipeline-alert",
                "--repo",
                repo,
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
    list_res = runner(
        [
            "gh",
            "issue",
            "list",
            "--repo",
            repo,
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
            stamp = _utc_now().strftime("%Y-%m-%d %H:%M UTC")
            comment_body = f"### Update ({stamp})\n\nThis failure occurred again.\n\n{body}"
            runner(
                [
                    "gh",
                    "issue",
                    "comment",
                    str(issue["number"]),
                    "--repo",
                    repo,
                    "--body",
                    comment_body,
                ],
                check=True,
                capture_output=True,
                text=True,
            )
            return str(issue["url"])

    create_res = runner(
        [
            "gh",
            "issue",
            "create",
            "--repo",
            repo,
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


def render_step_summary(
    *,
    mode: str,
    status: str,
    probe_report: dict[str, Any] | None = None,
    promoted_assets: list[str] | None = None,
    skipped_assets: list[str] | None = None,
    failures: list[dict[str, str]] | None = None,
    verify_status: str | None = None,
    pr_url: str | None = None,
    alert_urls: list[str] | None = None,
    release_tag: str | None = None,
    release_url: str | None = None,
    extra_markdown: str | None = None,
    repo: str = DEFAULT_REPO,
) -> str:
    """Render an STE-80 Markdown summary report for $GITHUB_STEP_SUMMARY."""
    status_messages = {
        "no_changes": "No upstream changes detected. No downloads ran and no pull request was created.",
        "no_diff": "Upstream probes saw metadata activity, but built hashes matched `main`.",
        "pr_updated": "Updated staged Boundary Snapshots and refreshed the monthly sync pull request.",
        "partial_failure": "Updated healthy Domains in the pull request and logged `pipeline-alert` issues for failed Domains.",
        "failed": "Pipeline stopped because verification or all requested downloads failed.",
        "published": "Promoted Boundary Snapshots, rebuilt dataset files from saved boundaries, and published the release.",
        "benchmark_done": "Ran the DuckDB spatial join benchmark against `boundaries-cache`.",
    }
    headline = status_messages.get(status, f"Run finished with status `{status}`.")

    lines = [
        f"## OSGB Grids Plus — `{mode}` ({status})",
        "",
        headline,
        "",
    ]
    if verify_status:
        lines.append(f"- **Verification (`verify_pipeline.py`)**: `{verify_status}`")
    if pr_url:
        lines.append(f"- **Pull Request**: {pr_url}")
    if release_tag and release_url:
        lines.append(f"- **CalVer Release**: [{release_tag}]({release_url})")
    elif release_tag:
        lines.append(f"- **CalVer Release**: `{release_tag}`")
    if alert_urls:
        for url in alert_urls:
            lines.append(f"- **Pipeline Alert**: {url}")
    lines.append("")

    if probe_report:
        lines.extend(
            [
                "### Upstream Probe Results",
                "",
                "| Target | Changed | Status | Detail |",
                "| --- | --- | --- | --- |",
            ]
        )
        for p in probe_report.get("probes", []):
            changed_text = "yes" if p.get("changed") else "no"
            lines.append(
                f"| `{p.get('target')}` | {changed_text} | `{p.get('status')}` | {p.get('detail')} |"
            )
        lines.append("")

    if failures:
        lines.extend(["### Failures", "", *_format_failure_lines(failures), ""])

    if promoted_assets is not None or skipped_assets is not None:
        lines.extend(
            ["### Staging Promotion (`boundaries-cache-staging` -> `boundaries-cache`)", ""]
        )
        if promoted_assets:
            lines.append("- Promoted: " + ", ".join(f"`{a}`" for a in promoted_assets))
        else:
            lines.append("- Promoted: none")
        if skipped_assets:
            lines.append(
                "- Skipped (SHA-256 unchanged): " + ", ".join(f"`{a}`" for a in skipped_assets)
            )
        lines.append("")

    if extra_markdown:
        lines.extend([extra_markdown.strip(), ""])

    lines.append(term_key_markdown(repo))
    return "\n".join(lines) + "\n"


def compute_next_calver(existing_tags: list[str], now: datetime | None = None) -> str:
    """Return the next bare CalVer YYYY.0M.MICRO tag for the current UTC month."""
    dt = (_utc_now() if now is None else now).astimezone(timezone.utc)
    prefix = f"{dt.year:04d}.{dt.month:02d}."
    pattern = re.compile(rf"^{re.escape(prefix)}(\d+)$")
    micros = [int(m.group(1)) for tag in existing_tags if (m := pattern.match(tag))]
    next_micro = max(micros) + 1 if micros else 0
    return f"{prefix}{next_micro}"


def list_release_tags(repo: str = DEFAULT_REPO) -> list[str]:
    """List existing GitHub Release tag names via gh CLI."""
    # shortcut: caps release tag lookup at 100 most recent releases; paginate via gh api if >100 releases exist in history
    res = subprocess.run(
        ["gh", "release", "list", "--repo", repo, "--limit", "100", "--json", "tagName"],
        check=True,
        capture_output=True,
        text=True,
    )
    items = json.loads(res.stdout or "[]")
    return [str(item["tagName"]) for item in items if "tagName" in item]


def promote_staging_assets(
    *,
    repo: str = DEFAULT_REPO,
    staging_tag: str = "boundaries-cache-staging",
    target_tag: str = RELEASE_TAG,
) -> dict[str, Any]:
    """Promote changed assets from boundaries-cache-staging to boundaries-cache."""
    staging_res = subprocess.run(
        ["gh", "api", f"repos/{repo}/releases/tags/{staging_tag}"],
        check=False,
        capture_output=True,
        text=True,
    )
    if staging_res.returncode != 0:
        return {"status": "no_staging_release", "promoted": [], "skipped": []}

    staging_assets = json.loads(staging_res.stdout).get("assets", [])
    if not staging_assets:
        return {"status": "empty_staging_release", "promoted": [], "skipped": []}

    target_res = subprocess.run(
        ["gh", "api", f"repos/{repo}/releases/tags/{target_tag}"],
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
                subprocess.run(["curl", "-fsSL", "-o", str(dst), url], check=True)
                paths_to_upload.append(dst)
                promoted.append(name)
            publish_release_assets(paths_to_upload, release_tag=target_tag, repo=repo)

    return {"status": "ok", "promoted": promoted, "skipped": skipped}


def _asset_licence_label(filename: str) -> str:
    if filename in (VICE_COUNTY_BRIDGE_ASSET_NAME, VICE_COUNTY_GPKG_ASSET_NAME):
        return VICE_COUNTY_LICENCE
    if filename == "bng_entities.parquet" or filename.endswith(".json") or filename == "SHA256SUMS":
        return DEFAULT_DATA_LICENCE
    return f"{DEFAULT_DATA_LICENCE} + OGL-UK-3.0"


def _asset_row_key(filename: str) -> str | None:
    if filename.endswith(".parquet"):
        return filename.removesuffix(".parquet")
    return None


def generate_datapackage(
    *,
    dist_dir: Path = Path("dist"),
    manifest_path: Path = Path("manifest.json"),
    snapshots_path: Path = Path("enrichment_snapshots.json"),
    out_path: Path = Path("datapackage.json"),
    repo: str = DEFAULT_REPO,
    version: str | None = None,
    base_url: str | None = None,
) -> dict[str, Any]:
    """Generate a Frictionless Data Package v2 descriptor from built outputs and manifests."""
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
    snapshots = json.loads(snapshots_path.read_text()) if snapshots_path.exists() else {}
    manifest_dl = str(manifest.get("download_url") or "")
    resolved_base = (
        base_url.rstrip("/")
        if base_url is not None
        else manifest_dl.rstrip("/")
        if manifest_dl
        else f"https://github.com/{repo}/releases/latest/download"
    )
    resolved_crs = str(manifest.get("crs") or DATASET_CRS)
    resolved_licence = str(manifest.get("licence") or DEFAULT_DATA_LICENCE)
    resolved_version = version if version is not None else dataset_version()

    def _resource(
        *,
        name: str,
        path: Path,
        fmt: str,
        mediatype: str,
        description: str,
        licence_ids: list[str],
        schema: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if not path.exists():
            raise FileNotFoundError(f"Missing asset for datapackage.json: {path}")
        entry: dict[str, Any] = {
            "name": name,
            "path": f"{resolved_base}/{path.name}",
            "format": fmt,
            "mediatype": mediatype,
            "bytes": path.stat().st_size,
            "hash": f"sha256:{sha256_file(path)}",
            "description": description,
            "licenses": [LICENCE_DEFS[lid] for lid in licence_ids],
        }
        if schema is not None:
            entry["schema"] = schema
        return entry

    resources: list[dict[str, Any]] = []
    for layer in GRID_LAYER_ORDER:
        res_label = layer.removeprefix("bng_grid_")
        resources.append(
            _resource(
                name=layer,
                path=dist_dir / f"{layer}.parquet",
                fmt="parquet",
                mediatype="application/vnd.apache.parquet",
                description=(
                    f"British National Grid ({resolved_crs}, OSGB36) {res_label} Grid Tiles "
                    "across the Great Britain 12NM extent."
                ),
                licence_ids=[resolved_licence, "OGL-UK-3.0"],
                schema={
                    "primaryKey": ["bng_ref"],
                    "fields": GRID_SCHEMA_FIELDS,
                    "crs": resolved_crs,
                },
            )
        )

    resources.extend(
        [
            _resource(
                name="bng_admin_bridge",
                path=dist_dir / "bng_admin_bridge.parquet",
                fmt="parquet",
                mediatype="application/vnd.apache.parquet",
                description=(
                    "Administrative Bridge linking Grid Tiles to six OGL-UK-3.0 Domains "
                    "(excludes vice_county)."
                ),
                licence_ids=[resolved_licence, "OGL-UK-3.0"],
                schema={"fields": BRIDGE_SCHEMA_FIELDS},
            ),
            _resource(
                name="bng_admin_bridge_vice_county",
                path=dist_dir / VICE_COUNTY_BRIDGE_ASSET_NAME,
                fmt="parquet",
                mediatype="application/vnd.apache.parquet",
                description=(
                    "Standalone Administrative Bridge for GPL-3.0-only Watsonian vice-counties "
                    "(omitted from osgb_grids.gpkg)."
                ),
                licence_ids=[VICE_COUNTY_LICENCE],
                schema={"fields": BRIDGE_SCHEMA_FIELDS},
            ),
            _resource(
                name="bng_entities",
                path=dist_dir / "bng_entities.parquet",
                fmt="parquet",
                mediatype="application/vnd.apache.parquet",
                description=(
                    "Distinct Entity lookup across all seven Domains with SPDX licence "
                    "and target_bridge_file hints."
                ),
                licence_ids=[resolved_licence],
                schema={"fields": ENTITIES_SCHEMA_FIELDS},
            ),
            _resource(
                name="osgb_grids_gpkg",
                path=dist_dir / "osgb_grids.gpkg",
                fmt="gpkg",
                mediatype="application/geopackage+sqlite3",
                description=(
                    f"All-in-one GeoPackage ({resolved_crs}) with seven Grid Tile layers and "
                    "the indexed permissive bng_admin_bridge table (zero vice_county rows)."
                ),
                licence_ids=[resolved_licence, "OGL-UK-3.0"],
            ),
            _resource(
                name="osgb_vice_counties_gpkg",
                path=dist_dir / VICE_COUNTY_GPKG_ASSET_NAME,
                fmt="gpkg",
                mediatype="application/geopackage+sqlite3",
                description=(
                    f"Standalone GPL-3.0-only GeoPackage ({resolved_crs}) with 111 Watsonian "
                    "vice-county polygons and the indexed bng_admin_bridge_vice_county attributes "
                    "table (GitHub Releases only)."
                ),
                licence_ids=[VICE_COUNTY_LICENCE],
            ),
            _resource(
                name="manifest",
                path=manifest_path,
                fmt="json",
                mediatype="application/json",
                description="Build manifest with provenance, versions, CRS, licences, and SHA-256 digests.",
                licence_ids=[resolved_licence],
            ),
            _resource(
                name="enrichment_snapshots",
                path=snapshots_path,
                fmt="json",
                mediatype="application/json",
                description="Boundary Snapshot index with authoritative source URLs, licences, and SHA-256 digests.",
                licence_ids=[resolved_licence],
            ),
        ]
    )

    package: dict[str, Any] = {
        "$schema": "https://datapackage.org/profiles/2.0/datapackage.json",
        "name": "osgb-grids-plus",
        "title": f"OSGB Grids Plus — British National Grid ({resolved_crs}, OSGB36)",
        "description": (
            f"Ready-to-use British National Grid ({resolved_crs}, OSGB36) Grid Tiles (100km to 1km) "
            "and pre-computed Administrative Bridge datasets across the Great Britain 12NM extent. "
            "Default outputs are permissive (CC-BY-4.0 / OGL-UK-3.0); GPL-3.0-only vice_county "
            "data ships separately in bng_admin_bridge_vice_county.parquet and "
            "osgb_vice_counties.gpkg."
        ),
        "version": resolved_version,
        "homepage": f"https://github.com/{repo}",
        "licenses": [LICENCE_DEFS[resolved_licence]],
        "contributors": [{"title": "Charles Roper", "roles": ["author", "maintainer"]}],
        "keywords": [
            "british-national-grid",
            "bng",
            "osgb",
            "osgb36",
            "epsg-27700",
            "geoparquet",
            "geopackage",
            "great-britain",
        ],
        "sources": collect_upstream_sources(manifest, snapshots),
        "resources": resources,
    }
    atomic_write_text(out_path, json.dumps(package, indent=2) + "\n")
    return package


def generate_sha256sums(paths: list[Path], out_path: Path) -> str:
    """Write a coreutils sha256sum-compatible checksum file covering paths (sorted by name)."""
    lines = [f"{sha256_file(path)}  {path.name}" for path in sorted(paths, key=lambda p: p.name)]
    text = "\n".join(lines) + "\n"
    atomic_write_text(out_path, text)
    return text


def _read_sha256sums_map(sums_path: Path) -> dict[str, str]:
    digests: dict[str, str] = {}
    for line in sums_path.read_text().splitlines():
        if line.strip():
            digest, name = line.split("  ", 1)
            digests[name] = digest
    return digests


def generate_metadata(
    *,
    dist_dir: Path = Path("dist"),
    manifest_path: Path = Path("manifest.json"),
    snapshots_path: Path = Path("enrichment_snapshots.json"),
    datapackage_path: Path = Path("datapackage.json"),
    sha256sums_path: Path | None = None,
    repo: str = DEFAULT_REPO,
    version: str | None = None,
) -> tuple[list[Path], Path]:
    """Generate datapackage.json and SHA256SUMS and return (all_assets, sha256sums_path)."""
    sums_out = sha256sums_path if sha256sums_path is not None else dist_dir / "SHA256SUMS"
    generate_datapackage(
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        out_path=datapackage_path,
        repo=repo,
        version=version,
    )
    hashed_assets = [
        *core_release_assets(dist_dir, manifest_path, snapshots_path),
        datapackage_path,
    ]
    generate_sha256sums(hashed_assets, sums_out)
    return [*hashed_assets, sums_out], sums_out


def render_release_notes(
    *,
    tag: str,
    assets: list[Path],
    manifest: dict[str, Any],
    repo: str = DEFAULT_REPO,
    digests: dict[str, str] | None = None,
    snapshots: dict[str, Any] | None = None,
    prev_manifest: dict[str, Any] | None = None,
    prev_snapshots: dict[str, Any] | None = None,
) -> str:
    """Render GitHub Release notes listing data changes, assets, digests, URLs, and licences."""
    outputs = manifest.get("outputs", {})
    dl_base = f"https://github.com/{repo}/releases/download/{tag}"
    lines = [
        f"## OSGB Grids Plus {tag}",
        "",
        "British National Grid (`EPSG:27700`, `OSGB36`) datasets across the Great Britain 12NM extent.",
        "This release follows bare CalVer (`YYYY.0M.MICRO`).",
        "",
    ]
    if prev_manifest is not None and prev_snapshots is not None and snapshots is not None:
        lines.extend(["### What changed in the data", ""])
        if has_meaningful_data_diff(prev_manifest, manifest, prev_snapshots, snapshots):
            lines.extend(
                [
                    "- **What changed:** One or more **Boundary Snapshot** or boundary cache SHA-256 hashes changed since the previous **Latest** release.",
                    "- **Why:** Aligns published **Grid Tiles** and **Administrative Bridge** tables with updated upstream UK boundaries.",
                    "",
                    render_data_diff_markdown(prev_manifest, manifest, prev_snapshots, snapshots),
                    "",
                ]
            )
        else:
            lines.extend(
                [
                    "- **What changed:** No **Boundary Snapshot** or boundary cache SHA-256 hashes changed since the previous **Latest** release (rebuild or metadata update).",
                    "- **Why:** Keeps published files, metadata, and checksums current with this repository state.",
                    "",
                ]
            )
    lines.extend(
        [
            "| Asset | Rows | Size | SHA-256 | Licence | Download |",
            "| --- | ---: | ---: | --- | --- | --- |",
        ]
    )
    for asset in assets:
        row_key = _asset_row_key(asset.name)
        rows_label = _fmt_int(outputs.get(row_key, {}).get("rows")) if row_key else "—"
        size_label = _fmt_bytes(asset.stat().st_size)
        digest = (
            digests[asset.name]
            if digests is not None and asset.name in digests
            else sha256_file(asset)
        )
        licence_label = _asset_licence_label(asset.name)
        url = f"{dl_base}/{asset.name}"
        lines.append(
            f"| `{asset.name}` | {rows_label} | {size_label} | `{digest}` | {licence_label} | {url} |"
        )
    lines.extend(
        [
            "",
            "### Licences",
            "",
            "- **Pipeline code:** `MIT` (`LICENSE`).",
            "- **Compiled and derived datasets:** `CC-BY-4.0` (`LICENSES/CC-BY-4.0.txt`).",
            "- **Upstream boundary data:** `OGL-UK-3.0` for Crown, ONS, and devolved sources (`bng_admin_bridge.parquet`, `osgb_grids.gpkg`, grids); `GPL-3.0-only` exclusively for the standalone `bng_admin_bridge_vice_county.parquet` and `osgb_vice_counties.gpkg` assets.",
            f"- See [`NOTICE`](https://github.com/{repo}/blob/main/NOTICE) and [`LICENSES/`](https://github.com/{repo}/tree/main/LICENSES) for full texts and attributions.",
            "",
            "Verify downloads with `sha256sum -c SHA256SUMS`.",
            "",
            f"For pipeline, code, and documentation changes, see [`CHANGELOG.md`](https://github.com/{repo}/blob/main/CHANGELOG.md).",
            "",
            term_key_markdown(repo),
        ]
    )
    return "\n".join(lines) + "\n"


def publish_calver_release(
    *,
    tag: str,
    repo: str = DEFAULT_REPO,
    dist_dir: Path = Path("dist"),
    manifest_path: Path = Path("manifest.json"),
    snapshots_path: Path = Path("enrichment_snapshots.json"),
    datapackage_path: Path = Path("datapackage.json"),
    sha256sums_path: Path | None = None,
    prev_manifest_path: Path | None = None,
    prev_snapshots_path: Path | None = None,
    dry_run: bool = False,
) -> str:
    """Publish a bare CalVer GitHub Release marked Latest, or return rendered notes if dry_run."""
    sums_path = sha256sums_path if sha256sums_path is not None else dist_dir / "SHA256SUMS"
    core_assets = core_release_assets(dist_dir, manifest_path, snapshots_path)
    missing = [str(p) for p in core_assets if not p.exists()]
    if missing:
        raise FileNotFoundError(f"Missing release asset(s): {missing}")

    if datapackage_path.exists() and sums_path.exists():
        assets = [*core_assets, datapackage_path, sums_path]
    elif dry_run:
        missing_meta = [str(p) for p in (datapackage_path, sums_path) if not p.exists()]
        raise FileNotFoundError(f"Missing pre-generated metadata file(s): {missing_meta}")
    else:
        assets, sums_path = generate_metadata(
            dist_dir=dist_dir,
            manifest_path=manifest_path,
            snapshots_path=snapshots_path,
            datapackage_path=datapackage_path,
            sha256sums_path=sums_path,
            repo=repo,
        )

    digests = _read_sha256sums_map(sums_path)
    digests[sums_path.name] = sha256_file(sums_path)
    manifest = json.loads(manifest_path.read_text())
    snapshots = json.loads(snapshots_path.read_text()) if snapshots_path.exists() else None
    prev_manifest = (
        json.loads(prev_manifest_path.read_text())
        if prev_manifest_path is not None and prev_manifest_path.exists()
        else None
    )
    prev_snapshots = (
        json.loads(prev_snapshots_path.read_text())
        if prev_snapshots_path is not None and prev_snapshots_path.exists()
        else None
    )
    notes = render_release_notes(
        tag=tag,
        assets=assets,
        manifest=manifest,
        repo=repo,
        digests=digests,
        snapshots=snapshots,
        prev_manifest=prev_manifest,
        prev_snapshots=prev_snapshots,
    )
    if dry_run:
        return notes

    create_res = subprocess.run(
        [
            "gh",
            "release",
            "create",
            tag,
            "--repo",
            repo,
            "--latest",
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
    publish_release_assets(assets, release_tag=tag, repo=repo)
    subprocess.run(
        ["gh", "release", "edit", RELEASE_TAG, "--repo", repo, "--latest=false"],
        check=False,
        capture_output=True,
        text=True,
    )
    return release_url


def render_hf_dataset_card(
    *,
    variant: Literal["permissive", "vice_county"],
    tag: str,
    repo: str = DEFAULT_REPO,
    hf_repo: str | None = None,
    sibling_hf_repo: str | None = None,
    manifest: dict[str, Any] | None = None,
) -> str:
    """Render a Hugging Face Dataset Card README.md with explicit YAML configs."""
    manifest_data = manifest or {}
    crs = str(manifest_data.get("crs") or DATASET_CRS)
    outputs = manifest_data.get("outputs", {})
    tags = [
        "geospatial",
        "geoparquet",
        "british-national-grid",
        "osgb",
        "osgb36",
        "epsg-27700",
        "great-britain",
    ]
    if variant == "permissive":
        resolved_hf_repo = hf_repo or DEFAULT_HF_REPO
        resolved_sibling = sibling_hf_repo or DEFAULT_HF_VICE_COUNTY_REPO
        parquets = HF_PERMISSIVE_PARQUETS
        pretty_name = f"OSGB Grids Plus — British National Grid ({crs})"
        # HF Hub has no built-in ogl-uk-3.0 tag, so pair cc-by-4.0 with other + license_name/link.
        licence_yaml = [
            "license:",
            f"  - {DEFAULT_DATA_LICENCE.lower()}",
            "  - other",
            "license_name: ogl-uk-3.0",
            f"license_link: {json.dumps(LICENCE_DEFS['OGL-UK-3.0']['path'])}",
        ]
        summary = (
            f"CORS-enabled Parquet mirror of OSGB Grids Plus release `{tag}` "
            f"({crs}, OSGB36) across the Great Britain 12NM extent. "
            "Includes the seven **Grid Tile** layers (`100km` to `1km`), the permissive "
            "`bng_admin_bridge` table (permissive `OGL-UK-3.0` Domains), and the factual "
            "`bng_entities` lookup catalogue."
        )
        licence_section = (
            f"- Compiled and derived datasets: `{DEFAULT_DATA_LICENCE}` (`LICENSES/{DEFAULT_DATA_LICENCE}.txt`).\n"
            "- Upstream boundary data: `OGL-UK-3.0` (`LICENSES/OGL-UK-3.0.txt`).\n"
            f"- `{VICE_COUNTY_LICENCE}` Watsonian vice-county rows are published separately in "
            f"[`{resolved_sibling}`](https://huggingface.co/datasets/{resolved_sibling})."
        )
    elif variant == "vice_county":
        resolved_hf_repo = hf_repo or DEFAULT_HF_VICE_COUNTY_REPO
        resolved_sibling = sibling_hf_repo or DEFAULT_HF_REPO
        parquets = HF_VICE_COUNTY_PARQUETS
        pretty_name = f"OSGB Grids Plus — Watsonian Vice-Counties ({crs})"
        tags.append("vice-counties")
        licence_yaml = [f"license: {VICE_COUNTY_LICENCE.lower().removesuffix('-only')}"]
        summary = (
            f"CORS-enabled Parquet mirror of the standalone `{VICE_COUNTY_LICENCE}` Watsonian "
            f"vice-county **Administrative Bridge** from OSGB Grids Plus release `{tag}` "
            f"({crs}, OSGB36)."
        )
        licence_section = (
            f"- Upstream vice-county boundaries (Biological Records Centre): `{VICE_COUNTY_LICENCE}` "
            f"(`LICENSES/{VICE_COUNTY_LICENCE}.txt`).\n"
            f"- Permissive **Grid Tile** layers and `OGL-UK-3.0` Domains are published "
            f"separately in [`{resolved_sibling}`](https://huggingface.co/datasets/{resolved_sibling})."
        )
    else:
        raise ValueError(f"Unsupported HF dataset card variant: {variant!r}")

    yaml_lines = [
        "---",
        f"pretty_name: {json.dumps(pretty_name)}",
        *licence_yaml,
        "tags:",
        *(f"  - {t}" for t in tags),
        "configs:",
    ]
    for idx, filename in enumerate(parquets):
        cfg_name = filename.removesuffix(".parquet")
        yaml_lines.append(f"  - config_name: {cfg_name}")
        if idx == 0:
            yaml_lines.append("    default: true")
        yaml_lines.extend(
            [
                "    data_files:",
                "      - split: train",
                f"        path: {json.dumps(filename)}",
            ]
        )
    yaml_lines.append("---")

    resolve_base = f"https://huggingface.co/datasets/{resolved_hf_repo}/resolve/main"
    table_lines = [
        "| File | Rows | CORS URL (`main`) |",
        "| --- | ---: | --- |",
    ]
    for filename in parquets:
        row_key = filename.removesuffix(".parquet")
        rows_label = _fmt_int(outputs.get(row_key, {}).get("rows"))
        table_lines.append(f"| `{filename}` | {rows_label} | `{resolve_base}/{filename}` |")

    body_lines = [
        "",
        f"# {pretty_name}",
        "",
        summary,
        "",
        f"- **Canonical release:** [`{tag}`](https://github.com/{repo}/releases/tag/{tag}) (GitHub Releases is the canonical source of truth; desktop GeoPackages `osgb_grids.gpkg` and `osgb_vice_counties.gpkg` and raw **Boundary Snapshot** caches live on GitHub Releases only).",
        f"- **Pinned mirror tag:** `{tag}` (`.../resolve/{tag}/<file>.parquet`).",
        f"- **Repository:** https://github.com/{repo}",
        "",
        "## Files",
        "",
        *table_lines,
        "",
        "## Licences",
        "",
        licence_section,
        "",
        "See `NOTICE` for full attribution statements and `SHA256SUMS` for canonical release checksums.",
        "",
    ]
    return "\n".join([*yaml_lines, *body_lines])


def stage_hf_repo(
    *,
    variant: Literal["permissive", "vice_county"],
    tag: str,
    stage_dir: Path,
    dist_dir: Path = Path("dist"),
    manifest_path: Path = Path("manifest.json"),
    snapshots_path: Path = Path("enrichment_snapshots.json"),
    datapackage_path: Path = Path("datapackage.json"),
    sha256sums_path: Path | None = None,
    notice_path: Path = Path("NOTICE"),
    licences_dir: Path = Path("LICENSES"),
    repo: str = DEFAULT_REPO,
    hf_repo: str | None = None,
    sibling_hf_repo: str | None = None,
) -> list[Path]:
    """Copy an explicit licence-scoped allowlist of release files and README.md into stage_dir."""
    sums_path = sha256sums_path if sha256sums_path is not None else dist_dir / "SHA256SUMS"
    meta_copies: list[tuple[Path, str]] = [
        (manifest_path, "manifest.json"),
        (snapshots_path, "enrichment_snapshots.json"),
        (sums_path, "SHA256SUMS"),
        (notice_path, "NOTICE"),
    ]
    if variant == "permissive":
        parquets = HF_PERMISSIVE_PARQUETS
        licences = HF_PERMISSIVE_LICENCES
        meta_copies.append((datapackage_path, "datapackage.json"))
    elif variant == "vice_county":
        parquets = HF_VICE_COUNTY_PARQUETS
        licences = HF_VICE_COUNTY_LICENCES
    else:
        raise ValueError(f"Unsupported HF staging variant: {variant!r}")

    copies: list[tuple[Path, Path]] = [
        *((dist_dir / name, stage_dir / name) for name in parquets),
        *((src, stage_dir / dest_name) for src, dest_name in meta_copies),
        *((licences_dir / name, stage_dir / "LICENSES" / name) for name in licences),
    ]
    missing = [str(src) for src, _ in copies if not src.is_file()]
    if missing:
        raise FileNotFoundError(f"Missing file(s) for HF {variant} mirror: {missing}")

    stage_dir.mkdir(parents=True, exist_ok=True)
    staged: list[Path] = []
    for src, dst in copies:
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
        staged.append(dst)

    manifest = json.loads(manifest_path.read_text())
    readme_path = stage_dir / "README.md"
    atomic_write_text(
        readme_path,
        render_hf_dataset_card(
            variant=variant,
            tag=tag,
            repo=repo,
            hf_repo=hf_repo,
            sibling_hf_repo=sibling_hf_repo,
            manifest=manifest,
        ),
    )
    staged.append(readme_path)
    return sorted(staged)


def sync_huggingface_mirror(
    *,
    tag: str,
    token: str | None = None,
    hf_repo: str = DEFAULT_HF_REPO,
    hf_vice_county_repo: str = DEFAULT_HF_VICE_COUNTY_REPO,
    repo: str = DEFAULT_REPO,
    dist_dir: Path = Path("dist"),
    manifest_path: Path = Path("manifest.json"),
    snapshots_path: Path = Path("enrichment_snapshots.json"),
    datapackage_path: Path = Path("datapackage.json"),
    sha256sums_path: Path | None = None,
    notice_path: Path = Path("NOTICE"),
    licences_dir: Path = Path("LICENSES"),
    api: Any | None = None,
) -> dict[str, Any]:
    """Stage and upload both Hugging Face Datasets mirrors and create matching CalVer tags."""
    if api is None:
        from huggingface_hub import HfApi

        api = HfApi(token=token)

    targets: tuple[tuple[Literal["permissive", "vice_county"], str, str], ...] = (
        ("permissive", hf_repo, hf_vice_county_repo),
        ("vice_county", hf_vice_county_repo, hf_repo),
    )
    repos_report: dict[str, dict[str, Any]] = {}
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_root = Path(tmpdir)
        # Stage both repos before any API mutation so missing inputs cannot leave a half-synced release.
        staged_targets: list[
            tuple[Literal["permissive", "vice_county"], str, Path, list[Path]]
        ] = []
        for variant, target_repo, sibling_repo in targets:
            stage_dir = tmp_root / variant
            staged = stage_hf_repo(
                variant=variant,
                tag=tag,
                stage_dir=stage_dir,
                dist_dir=dist_dir,
                manifest_path=manifest_path,
                snapshots_path=snapshots_path,
                datapackage_path=datapackage_path,
                sha256sums_path=sha256sums_path,
                notice_path=notice_path,
                licences_dir=licences_dir,
                repo=repo,
                hf_repo=target_repo,
                sibling_hf_repo=sibling_repo,
            )
            staged_targets.append((variant, target_repo, stage_dir, staged))

        for variant, target_repo, stage_dir, staged in staged_targets:
            api.create_repo(repo_id=target_repo, repo_type="dataset", exist_ok=True)
            commit = api.upload_folder(
                repo_id=target_repo,
                folder_path=str(stage_dir),
                commit_message=f"chore(release): sync {tag}",
                repo_type="dataset",
            )
            commit_oid = getattr(commit, "oid", None)
            tag_kwargs: dict[str, Any] = {
                "tag": tag,
                "tag_message": f"Mirror of GitHub Release {tag}",
                "repo_type": "dataset",
                "exist_ok": True,
            }
            if commit_oid:
                tag_kwargs["revision"] = commit_oid
            api.create_tag(target_repo, **tag_kwargs)
            repos_report[target_repo] = {
                "variant": variant,
                "tag": tag,
                "url": f"https://huggingface.co/datasets/{target_repo}",
                "files": [p.relative_to(stage_dir).as_posix() for p in staged],
            }
    return {"status": "synced", "tag": tag, "repos": repos_report}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="CI helper commands for OSGB Grids Plus.")
    sub = parser.add_subparsers(dest="command", required=True)

    diff_p = sub.add_parser("diff-summary", help="Generate STE-80 PR body markdown.")
    diff_p.add_argument("--old-manifest", type=Path, required=True)
    diff_p.add_argument("--new-manifest", type=Path, required=True)
    diff_p.add_argument("--old-snapshots", type=Path, required=True)
    diff_p.add_argument("--new-snapshots", type=Path, required=True)
    diff_p.add_argument("--probe-json", type=Path, default=None)
    diff_p.add_argument("--failures-json", type=Path, default=None)
    diff_p.add_argument("--repo", default=DEFAULT_REPO)
    diff_p.add_argument("--branch", default="sync/monthly-boundaries")
    diff_p.add_argument("--staging-tag", default="boundaries-cache-staging")
    diff_p.add_argument("--out", type=Path, required=True)

    sum_p = sub.add_parser("step-summary", help="Generate STE-80 $GITHUB_STEP_SUMMARY markdown.")
    sum_p.add_argument("--mode", required=True)
    sum_p.add_argument("--status", required=True)
    sum_p.add_argument("--probe-json", type=Path, default=None)
    sum_p.add_argument("--failures-json", type=Path, default=None)
    sum_p.add_argument("--promote-json", type=Path, default=None)
    sum_p.add_argument("--verify-status", default=None)
    sum_p.add_argument("--pr-url", default=None)
    sum_p.add_argument("--alert-url", action="append", dest="alert_urls", default=[])
    sum_p.add_argument("--release-tag", default=None)
    sum_p.add_argument("--release-url", default=None)
    sum_p.add_argument("--extra-md-file", type=Path, default=None)
    sum_p.add_argument("--repo", default=DEFAULT_REPO)
    sum_p.add_argument("--out", type=Path, required=True)

    alert_p = sub.add_parser("alert", help="Create or comment on a deduplicated pipeline-alert.")
    alert_p.add_argument("--repo", default=DEFAULT_REPO)
    alert_p.add_argument("--alert-key", required=True)
    alert_p.add_argument("--title", required=True)
    alert_p.add_argument("--domain", default=None)
    alert_p.add_argument("--stage", required=True)
    alert_p.add_argument("--error-file", type=Path, default=None)
    alert_p.add_argument("--error", default="")
    alert_p.add_argument("--diff-file", type=Path, default=None)
    alert_p.add_argument("--run-url", default="")

    check_diff_p = sub.add_parser(
        "has-data-diff", help="Exit 0 if snapshot or boundary SHA-256 hashes changed, else 1."
    )
    check_diff_p.add_argument("--old-manifest", type=Path, required=True)
    check_diff_p.add_argument("--new-manifest", type=Path, required=True)
    check_diff_p.add_argument("--old-snapshots", type=Path, required=True)
    check_diff_p.add_argument("--new-snapshots", type=Path, required=True)

    cal_p = sub.add_parser("next-calver", help="Compute next bare CalVer YYYY.0M.MICRO tag.")
    cal_p.add_argument("--repo", default=DEFAULT_REPO)

    prom_p = sub.add_parser("promote-staging", help="Promote staged snapshots to boundaries-cache.")
    prom_p.add_argument("--repo", default=DEFAULT_REPO)
    prom_p.add_argument("--staging-tag", default="boundaries-cache-staging")
    prom_p.add_argument("--target-tag", default=RELEASE_TAG)
    prom_p.add_argument("--json-out", type=Path, default=None)

    meta_p = sub.add_parser(
        "generate-metadata", help="Generate Frictionless datapackage.json and SHA256SUMS."
    )
    meta_p.add_argument("--dist-dir", type=Path, default=Path("dist"))
    meta_p.add_argument("--manifest", type=Path, default=Path("manifest.json"))
    meta_p.add_argument("--snapshots", type=Path, default=Path("enrichment_snapshots.json"))
    meta_p.add_argument("--datapackage-out", type=Path, default=Path("datapackage.json"))
    meta_p.add_argument("--sha256sums-out", type=Path, default=None)
    meta_p.add_argument("--repo", default=DEFAULT_REPO)
    meta_p.add_argument("--version", default=None)

    rel_p = sub.add_parser("publish-release", help="Publish bare CalVer release marked Latest.")
    rel_p.add_argument("--tag", required=True)
    rel_p.add_argument("--repo", default=DEFAULT_REPO)
    rel_p.add_argument("--prev-manifest", type=Path, default=None)
    rel_p.add_argument("--prev-snapshots", type=Path, default=None)
    rel_p.add_argument("--json-out", type=Path, default=None)
    rel_p.add_argument(
        "--dry-run",
        action="store_true",
        help="Print rendered release notes without creating a release or uploading assets.",
    )

    hf_p = sub.add_parser(
        "sync-huggingface",
        help="Mirror Parquet and metadata assets to dual Hugging Face Datasets repositories.",
    )
    hf_p.add_argument("--tag", required=True)
    hf_p.add_argument("--repo", default=DEFAULT_REPO)
    hf_p.add_argument("--hf-repo", default=DEFAULT_HF_REPO)
    hf_p.add_argument("--hf-vice-county-repo", default=DEFAULT_HF_VICE_COUNTY_REPO)
    hf_p.add_argument("--dist-dir", type=Path, default=Path("dist"))
    hf_p.add_argument("--manifest", type=Path, default=Path("manifest.json"))
    hf_p.add_argument("--snapshots", type=Path, default=Path("enrichment_snapshots.json"))
    hf_p.add_argument("--datapackage", type=Path, default=Path("datapackage.json"))
    hf_p.add_argument("--sha256sums", type=Path, default=None)
    hf_p.add_argument("--notice", type=Path, default=Path("NOTICE"))
    hf_p.add_argument("--licences-dir", type=Path, default=Path("LICENSES"))
    hf_p.add_argument("--json-out", type=Path, default=None)

    args = parser.parse_args(argv)

    if args.command == "diff-summary":
        body = render_pr_body(
            json.loads(args.old_manifest.read_text()),
            json.loads(args.new_manifest.read_text()),
            json.loads(args.old_snapshots.read_text()),
            json.loads(args.new_snapshots.read_text()),
            probe_report=json.loads(args.probe_json.read_text()) if args.probe_json else None,
            failures=json.loads(args.failures_json.read_text()) if args.failures_json else None,
            repo=args.repo,
            branch=args.branch,
            staging_tag=args.staging_tag,
        )
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(body)
        return 0

    if args.command == "step-summary":
        promote_data = (
            json.loads(args.promote_json.read_text())
            if args.promote_json and args.promote_json.exists()
            else None
        )
        md = render_step_summary(
            mode=args.mode,
            status=args.status,
            probe_report=(
                json.loads(args.probe_json.read_text())
                if args.probe_json and args.probe_json.exists()
                else None
            ),
            failures=(
                json.loads(args.failures_json.read_text())
                if args.failures_json and args.failures_json.exists()
                else None
            ),
            promoted_assets=promote_data.get("promoted") if promote_data else None,
            skipped_assets=promote_data.get("skipped") if promote_data else None,
            verify_status=args.verify_status,
            pr_url=args.pr_url,
            alert_urls=args.alert_urls or None,
            release_tag=args.release_tag,
            release_url=args.release_url,
            extra_markdown=(
                args.extra_md_file.read_text()
                if args.extra_md_file and args.extra_md_file.exists()
                else None
            ),
            repo=args.repo,
        )
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(md)
        return 0

    if args.command == "alert":
        err_text = args.error_file.read_text() if args.error_file else args.error
        diff_text = args.diff_file.read_text() if args.diff_file and args.diff_file.exists() else ""
        body = render_alert_body(
            alert_key=args.alert_key,
            title=args.title,
            domain=args.domain,
            stage=args.stage,
            error=err_text or "No error detail captured.",
            diff_text=diff_text,
            run_url=args.run_url,
            repo=args.repo,
        )
        url = upsert_pipeline_alert(
            repo=args.repo,
            alert_key=args.alert_key,
            title=args.title,
            body=body,
        )
        print(url, flush=True)
        return 0

    if args.command == "has-data-diff":
        changed = has_meaningful_data_diff(
            json.loads(args.old_manifest.read_text()),
            json.loads(args.new_manifest.read_text()),
            json.loads(args.old_snapshots.read_text()),
            json.loads(args.new_snapshots.read_text()),
        )
        return 0 if changed else 1

    if args.command == "next-calver":
        tag = compute_next_calver(list_release_tags(args.repo))
        print(tag, flush=True)
        return 0

    if args.command == "promote-staging":
        result = promote_staging_assets(
            repo=args.repo, staging_tag=args.staging_tag, target_tag=args.target_tag
        )
        if args.json_out is not None:
            args.json_out.parent.mkdir(parents=True, exist_ok=True)
            args.json_out.write_text(json.dumps(result, indent=2) + "\n")
        print(json.dumps(result), flush=True)
        return 0

    if args.command == "generate-metadata":
        generate_metadata(
            dist_dir=args.dist_dir,
            manifest_path=args.manifest,
            snapshots_path=args.snapshots,
            datapackage_path=args.datapackage_out,
            sha256sums_path=args.sha256sums_out,
            repo=args.repo,
            version=args.version,
        )
        return 0

    if args.command == "publish-release":
        result = publish_calver_release(
            tag=args.tag,
            repo=args.repo,
            prev_manifest_path=args.prev_manifest,
            prev_snapshots_path=args.prev_snapshots,
            dry_run=args.dry_run,
        )
        if args.json_out is not None:
            args.json_out.parent.mkdir(parents=True, exist_ok=True)
            payload = (
                {"tag": args.tag, "dry_run": True, "url": None}
                if args.dry_run
                else {"tag": args.tag, "url": result}
            )
            args.json_out.write_text(json.dumps(payload, indent=2) + "\n")
        print(result, end="" if args.dry_run else "\n", flush=True)
        return 0

    if args.command == "sync-huggingface":
        result = sync_huggingface_mirror(
            tag=args.tag,
            token=os.environ.get("HF_TOKEN") or None,
            hf_repo=args.hf_repo,
            hf_vice_county_repo=args.hf_vice_county_repo,
            repo=args.repo,
            dist_dir=args.dist_dir,
            manifest_path=args.manifest,
            snapshots_path=args.snapshots,
            datapackage_path=args.datapackage,
            sha256sums_path=args.sha256sums,
            notice_path=args.notice,
            licences_dir=args.licences_dir,
        )
        if args.json_out is not None:
            args.json_out.parent.mkdir(parents=True, exist_ok=True)
            args.json_out.write_text(json.dumps(result, indent=2) + "\n")
        print(json.dumps(result), flush=True)
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
