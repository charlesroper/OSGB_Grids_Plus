"""STE-80 reporting renderers for OSGB Grids Plus CI workflows."""

from __future__ import annotations

from typing import Any

from pipeline_common import (
    BRIDGE_ASSET_NAME,
    DEFAULT_REPO,
    ENRICHMENT_SNAPSHOTS_ASSET_NAME,
    GRID_LAYER_ORDER,
    GRID_RESOLUTIONS,
    MANIFEST_ASSET_NAME,
    RELEASE_ASSETS,
    RELEASE_ASSETS_BY_NAME,
    RELEASE_TAG,
    STAGING_RELEASE_TAG,
    fmt_code_list,
)
from pipeline_common import fmt_int as _fmt_int


def term_key_markdown(repo: str = DEFAULT_REPO) -> str:
    """Return the inline STE-80 glossary key for project domain terms."""
    base = f"https://github.com/{repo}/blob/main"
    resolution_text = fmt_code_list([spec.label for spec in GRID_RESOLUTIONS], "or")
    bridge_key = RELEASE_ASSETS_BY_NAME[BRIDGE_ASSET_NAME].key
    return "\n".join(
        [
            "### Term Key",
            "",
            "- **Domain**: One administrative dataset group in `enrichments.toml` (for example `country` or `national_park`).",
            "- **Entity**: One named area inside a Domain (for example `Wales` or `Eryri`).",
            "- **Boundary Snapshot**: The saved GeoParquet file for a Domain in `boundaries-cache` or `boundaries-cache-staging`.",
            f"- **Administrative Bridge**: The `{bridge_key}` table that links each Grid Tile to intersecting Entities.",
            f"- **Grid Tile**: One equal-area unit of the British National Grid (BNG) at one of its standard resolutions ({resolution_text}).",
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

    for spec in RELEASE_ASSETS:
        if spec.location != "dist" or spec.key in GRID_LAYER_ORDER:
            continue
        output_name = spec.key
        old_output = old_outputs.get(output_name, {})
        new_output = new_outputs.get(output_name, {})
        lines.append(
            f"| `{output_name}` | {_fmt_int(old_output.get('rows'))} -> "
            f"{_fmt_int(new_output.get('rows'))} | "
            f"{_fmt_sha_change(old_output.get('sha256'), new_output.get('sha256'))} |"
        )
    return "\n".join(lines)


def _staged_snapshot_downloads(
    old_snapshots: dict[str, Any], new_snapshots: dict[str, Any]
) -> list[tuple[str, str]]:
    """Return (dest_path, filename) pairs for Domains whose Boundary Snapshot changed."""
    old_domains = old_snapshots.get("domains", {})
    new_domains = new_snapshots.get("domains", {})
    downloads: list[tuple[str, str]] = []
    for domain in sorted(new_domains):
        old_dom = old_domains.get(domain, {})
        new_dom = new_domains[domain]
        intact_changed = domain not in old_domains or (
            old_dom.get("intact", {}).get("sha256") != new_dom.get("intact", {}).get("sha256")
        )
        sub_changed = domain not in old_domains or (
            old_dom.get("subdivided", {}).get("sha256")
            != new_dom.get("subdivided", {}).get("sha256")
        )
        if not (intact_changed or sub_changed):
            continue
        for kind, default_name in (
            ("intact", f"{domain}.parquet"),
            ("subdivided", f"{domain}_subdivided.parquet"),
        ):
            meta = new_dom.get(kind) or {}
            filename = meta.get("filename") or default_name
            dest = meta.get("path") or f"data/cache/enrichments/{filename}"
            downloads.append((dest, filename))
    return downloads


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
    staging_tag: str = STAGING_RELEASE_TAG,
) -> str:
    """Render the STE-80 pull request body with data diff and copy-paste reviewer actions."""
    staging_base = f"https://github.com/{repo}/releases/download/{staging_tag}"
    prod_base = f"https://github.com/{repo}/releases/download/{RELEASE_TAG}"
    old_bc = old_manifest.get("boundary_cache", {})
    new_bc = new_manifest.get("boundary_cache", {})
    boundary_cache_changed = old_bc.get("sha256") != new_bc.get("sha256") or old_bc.get(
        "boundary_sources_sha256"
    ) != new_bc.get("boundary_sources_sha256")
    cache_tag = staging_tag if boundary_cache_changed else RELEASE_TAG
    cache_base = staging_base if boundary_cache_changed else prod_base
    staged_snapshots = _staged_snapshot_downloads(old_snapshots, new_snapshots)
    mkdir_dirs = "data/cache data/cache/enrichments" if staged_snapshots else "data/cache"
    cache_step_label = (
        f"2. Download the boundary cache (`{cache_tag}`) and updated **Boundary Snapshot** files (`{staging_tag}`):"
        if staged_snapshots
        else f"2. Download the boundary cache and metadata from `{cache_tag}`:"
    )
    lines = [
        "## Monthly Boundary Sync",
        "",
        f"This pull request updates boundary metadata in `{MANIFEST_ASSET_NAME}`, `{ENRICHMENT_SNAPSHOTS_ASSET_NAME}`, `datapackage.json`, and `docs/assets/*.svg`.",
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
            cache_step_label,
            "   ```bash",
            f"   mkdir -p {mkdir_dirs}",
            f"   curl -fsSL -o data/cache/gb_12nm_subdivided.parquet {cache_base}/gb_12nm_subdivided.parquet",
            f"   curl -fsSL -o data/cache/boundary_sources.json {cache_base}/boundary_sources.json",
            *(
                f"   curl -fsSL -o {dest} {staging_base}/{filename}"
                for dest, filename in staged_snapshots
            ),
            "   ```",
            f"3. Rebuild grid layers, hydrate unchanged **Boundary Snapshot** files from `{RELEASE_TAG}`, rebuild the **Administrative Bridge**, regenerate metadata, and verify:",
            "   ```bash",
            "   uv run build_grids.py",
            f"   uv run build_bridge.py --release-base-url {prod_base}",
            f"   uv run python -c 'from boundary_snapshots import BoundarySnapshotStore; BoundarySnapshotStore(release_base_url=\"{prod_base}\").hydrate_intact_snapshots()'",
            f"   uv run ci_sync.py generate-metadata --repo {repo}",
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
        "failed": "Pipeline stopped because a workflow step, download, or verification failed.",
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
