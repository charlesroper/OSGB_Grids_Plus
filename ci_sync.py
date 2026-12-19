#!/usr/bin/env -S uv run
"""CI helpers for STE-80 PR/alert/summary generation, staging promotion, and CalVer releases."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from fetch_enrichments import publish_release_assets
from pipeline_common import DEFAULT_REPO, RELEASE_TAG

GRID_LAYER_ORDER = (
    "bng_grid_100km",
    "bng_grid_50km",
    "bng_grid_20km",
    "bng_grid_10km",
    "bng_grid_5km",
    "bng_grid_2km",
    "bng_grid_1km",
)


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
            "- **Entity**: One named area inside a Domain (for example `Wales` or `Snowdonia`).",
            "- **Boundary Snapshot**: The saved GeoParquet file for a Domain in `boundaries-cache` or `boundaries-cache-staging`.",
            "- **Administrative Bridge**: The `bng_admin_bridge` table that links each Grid Tile to intersecting Entities.",
            "- **Grid Tile**: One British National Grid square (`100km`, `50km`, `20km`, `10km`, `5km`, `2km`, or `1km`).",
            "",
            f"For full definitions and procedures, read [`GLOSSARY.md`]({base}/GLOSSARY.md) and [`docs/RUNBOOK.md`]({base}/docs/RUNBOOK.md).",
        ]
    )


def _fmt_int(value: Any) -> str:
    if isinstance(value, bool) or value is None:
        return "—"
    if isinstance(value, int):
        return f"{value:,}"
    return str(value)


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
        "This pull request updates boundary metadata in `manifest.json`, `enrichment_snapshots.json`, and `docs/assets/*.svg`.",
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


def publish_calver_release(
    *,
    tag: str,
    repo: str = DEFAULT_REPO,
    dist_dir: Path = Path("dist"),
    manifest_path: Path = Path("manifest.json"),
    snapshots_path: Path = Path("enrichment_snapshots.json"),
) -> str:
    """Publish a bare CalVer GitHub Release marked Latest with all dist deliverables."""
    assets = [
        *(dist_dir / f"{layer}.parquet" for layer in GRID_LAYER_ORDER),
        dist_dir / "bng_admin_bridge.parquet",
        dist_dir / "bng_admin_bridge_vice_county.parquet",
        dist_dir / "bng_entities.parquet",
        dist_dir / "osgb_grids.gpkg",
        manifest_path,
        snapshots_path,
    ]
    missing = [str(p) for p in assets if not p.exists()]
    if missing:
        raise FileNotFoundError(f"Missing release asset(s): {missing}")

    manifest = json.loads(manifest_path.read_text())
    outputs = manifest.get("outputs", {})
    notes_lines = [
        f"## OSGB Grids Plus {tag}",
        "",
        "British National Grid (`EPSG:27700`) datasets across the Great Britain 12NM extent.",
        "This release follows bare CalVer (`YYYY.0M.MICRO`).",
        "",
        "| Output | Rows |",
        "| --- | ---: |",
    ]
    for layer in GRID_LAYER_ORDER:
        notes_lines.append(
            f"| `{layer}.parquet` | {_fmt_int(outputs.get(layer, {}).get('rows'))} |"
        )
    notes_lines.append(
        f"| `bng_admin_bridge.parquet` | {_fmt_int(outputs.get('bng_admin_bridge', {}).get('rows'))} |"
    )
    notes_lines.append(
        f"| `bng_admin_bridge_vice_county.parquet` | "
        f"{_fmt_int(outputs.get('bng_admin_bridge_vice_county', {}).get('rows'))} |"
    )
    notes_lines.append(
        f"| `bng_entities.parquet` | {_fmt_int(outputs.get('bng_entities', {}).get('rows'))} |"
    )
    notes_lines.extend(["", term_key_markdown(repo)])
    notes = "\n".join(notes_lines) + "\n"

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

    rel_p = sub.add_parser("publish-release", help="Publish bare CalVer release marked Latest.")
    rel_p.add_argument("--tag", required=True)
    rel_p.add_argument("--repo", default=DEFAULT_REPO)
    rel_p.add_argument("--json-out", type=Path, default=None)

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

    if args.command == "publish-release":
        url = publish_calver_release(tag=args.tag, repo=args.repo)
        if args.json_out is not None:
            args.json_out.parent.mkdir(parents=True, exist_ok=True)
            args.json_out.write_text(json.dumps({"tag": args.tag, "url": url}, indent=2) + "\n")
        print(url, flush=True)
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
