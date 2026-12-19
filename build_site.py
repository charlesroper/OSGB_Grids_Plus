#!/usr/bin/env -S uv run
"""Build the static GitHub Pages landing site from manifest.json and enrichment_snapshots.json."""

from __future__ import annotations

import argparse
import html
import json
import re
import shutil
import sys
from pathlib import Path
from typing import Any

from ci_sync import DEFAULT_HF_REPO, DEFAULT_HF_VICE_COUNTY_REPO, _fmt_bytes, _fmt_int
from pipeline_common import (
    DATASET_CRS,
    DEFAULT_DATA_LICENCE,
    DEFAULT_REPO,
    GRID_LAYER_ORDER,
    LATEST_DOWNLOAD_URL,
    VICE_COUNTY_LICENCE,
    atomic_write_text,
)

DEFAULT_SITE_DIR = Path("site")
DEFAULT_TEMPLATE = DEFAULT_SITE_DIR / "index.template.html"
DEFAULT_MANIFEST = Path("manifest.json")
DEFAULT_SNAPSHOTS = Path("enrichment_snapshots.json")
DEFAULT_LLMS = Path("llms.txt")
DEFAULT_ASSETS_DIR = Path("docs/assets")
DEFAULT_OUT_DIR = Path("_site")
DEFAULT_PAGES_URL = "https://charlesroper.github.io/OSGB_Grids_Plus/"

PLACEHOLDER_RE = re.compile(r"\{\{[A-Z0-9_]+\}\}")

GRID_LAYER_META: dict[str, tuple[str, str, str]] = {
    "bng_grid_100km": ("100km", "Two-letter 100km prefix", "TQ"),
    "bng_grid_50km": ("50km", "Quadrant (NW/NE/SW/SE on 100km)", "TQSW"),
    "bng_grid_20km": ("20km", "SW-corner even-digit Hectad", "TQ28"),
    "bng_grid_10km": ("10km", "Hectad (100km prefix + 2 digits)", "TQ38"),
    "bng_grid_5km": ("5km", "Quadrant (NW/NE/SW/SE on Hectad)", "TQ38SW"),
    "bng_grid_2km": ("2km", "DINTY Tetrad (A–Z omitting O)", "TQ38A"),
    "bng_grid_1km": ("1km", "Monad (100km prefix + 4 digits)", "TQ3080"),
}

SUPPORTING_ASSETS: tuple[tuple[str, str, str, str, str], ...] = (
    (
        "bng_admin_bridge",
        "bng_admin_bridge.parquet",
        "Administrative Bridge (six OGL-UK-3.0 Domains)",
        f"{DEFAULT_DATA_LICENCE} + OGL-UK-3.0",
        "permissive",
    ),
    (
        "bng_admin_bridge_vice_county",
        "bng_admin_bridge_vice_county.parquet",
        "Administrative Bridge: Watsonian vice-counties (Parquet-only)",
        VICE_COUNTY_LICENCE,
        "vice_county",
    ),
    (
        "bng_entities",
        "bng_entities.parquet",
        "Entity lookup across all seven Domains (licence and bridge-file hints)",
        DEFAULT_DATA_LICENCE,
        "permissive",
    ),
    (
        "osgb_grids_gpkg",
        "osgb_grids.gpkg",
        "All-in-one GeoPackage (seven Grid Tile layers + permissive bridge)",
        f"{DEFAULT_DATA_LICENCE} + OGL-UK-3.0",
        "github_only",
    ),
)

SPDX_MAP: dict[str, str] = {
    "OGL v3.0": "OGL-UK-3.0",
    "GPL-3.0": VICE_COUNTY_LICENCE,
}


def _esc(value: object) -> str:
    return html.escape(str(value), quote=True)


def _normalise_licence(raw: object) -> str:
    text = str(raw or "—")
    return SPDX_MAP.get(text, text)


def _licence_badge(licence: str) -> str:
    if licence == VICE_COUNTY_LICENCE:
        cls = "licence-tag licence-tag--gpl"
    elif "OGL-UK-3.0" in licence:
        cls = "licence-tag licence-tag--ogl"
    else:
        cls = "licence-tag licence-tag--cc"
    return f'<span class="{cls}">{_esc(licence)}</span>'


def _fmt_size(entry: dict[str, Any]) -> str:
    size = entry.get("size_bytes")
    if isinstance(size, int) and not isinstance(size, bool):
        return _fmt_bytes(size)
    return "—"


def _date_only(raw: str | None) -> str:
    if not raw:
        return "—"
    return raw.strip()[:10] or "—"


def render_site_html(
    *,
    template: str,
    manifest: dict[str, Any],
    snapshots: dict[str, Any],
    repo: str = DEFAULT_REPO,
    hf_repo: str = DEFAULT_HF_REPO,
    hf_vc_repo: str = DEFAULT_HF_VICE_COUNTY_REPO,
    pages_url: str = DEFAULT_PAGES_URL,
    release_tag: str | None = None,
    release_date: str | None = None,
) -> str:
    """Render the static landing page HTML with live stats from manifest and snapshot JSON."""
    outputs = manifest.get("outputs", {})
    enrich_domains = manifest.get("enrichments", {}).get("domains", {})
    snap_domains = snapshots.get("domains", {})
    versions = manifest.get("versions", {})

    resolved_tag = (release_tag or "").strip() or str(manifest.get("release_tag") or "latest")
    repo_url = f"https://github.com/{repo}"
    if resolved_tag == "latest":
        release_page_url = f"{repo_url}/releases/latest"
        github_download_base = LATEST_DOWNLOAD_URL
    else:
        release_page_url = f"{repo_url}/releases/tag/{resolved_tag}"
        github_download_base = f"{repo_url}/releases/download/{resolved_tag}/"

    hf_repo_url = f"https://huggingface.co/datasets/{hf_repo}"
    hf_vc_repo_url = f"https://huggingface.co/datasets/{hf_vc_repo}"
    hf_resolve_base = f"{hf_repo_url}/resolve/main"
    hf_vc_resolve_base = f"{hf_vc_repo_url}/resolve/main"

    built_date = _date_only(str(manifest.get("built_at") or ""))
    resolved_date = _date_only(release_date) if release_date else built_date

    grid_rows: list[str] = []
    total_tiles = 0
    for layer in GRID_LAYER_ORDER:
        tile_size, naming_rule, example_ref = GRID_LAYER_META[layer]
        entry = outputs.get(layer, {})
        rows = entry.get("rows")
        if isinstance(rows, int) and not isinstance(rows, bool):
            total_tiles += rows
        filename = f"{layer}.parquet"
        gh_url = _esc(f"{github_download_base}{filename}")
        hf_url = _esc(f"{hf_resolve_base}/{filename}")
        grid_rows.append(
            "              <tr>"
            f"<td><code>{_esc(filename)}</code></td>"
            f"<td>{_esc(tile_size)}</td>"
            f"<td>{_esc(naming_rule)}</td>"
            f"<td><code>{_esc(example_ref)}</code></td>"
            f'<td class="num">{_esc(_fmt_int(rows))}</td>'
            f'<td class="num">{_esc(_fmt_size(entry))}</td>'
            f'<td><span class="asset-links"><a class="govuk-link" href="{gh_url}">GitHub</a>'
            f'<a class="govuk-link" href="{hf_url}">HF CORS</a></span></td>'
            "</tr>"
        )

    supporting_rows: list[str] = []
    for key, filename, description, licence, mirror_mode in SUPPORTING_ASSETS:
        entry = outputs.get(key, {})
        gh_url = _esc(f"{github_download_base}{filename}")
        if mirror_mode == "permissive":
            mirror_html = (
                f'<a class="govuk-link" href="{_esc(f"{hf_resolve_base}/{filename}")}">HF CORS</a>'
            )
        elif mirror_mode == "vice_county":
            mirror_html = f'<a class="govuk-link" href="{_esc(f"{hf_vc_resolve_base}/{filename}")}">HF CORS</a>'
        else:
            mirror_html = "<span>Releases only</span>"
        supporting_rows.append(
            "              <tr>"
            f"<td><code>{_esc(filename)}</code></td>"
            f"<td>{_esc(description)}</td>"
            f'<td class="num">{_esc(_fmt_int(entry.get("rows")))}</td>'
            f'<td class="num">{_esc(_fmt_size(entry))}</td>'
            f"<td>{_licence_badge(licence)}</td>"
            f'<td><span class="asset-links"><a class="govuk-link" href="{gh_url}">GitHub</a>'
            f"{mirror_html}</span></td>"
            "</tr>"
        )

    domain_keys = list(enrich_domains.keys()) or list(snap_domains.keys())
    domain_rows: list[str] = []
    total_entities = 0
    for domain in domain_keys:
        m_meta = enrich_domains.get(domain, {})
        s_meta = snap_domains.get(domain, {})
        entity_count = s_meta.get("entity_count")
        if isinstance(entity_count, int) and not isinstance(entity_count, bool):
            total_entities += entity_count
        licence = _normalise_licence(s_meta.get("licence"))
        target_file = (
            "bng_admin_bridge_vice_county.parquet"
            if licence == VICE_COUNTY_LICENCE
            else "bng_admin_bridge.parquet"
        )
        domain_rows.append(
            "              <tr>"
            f"<td><code>{_esc(domain)}</code></td>"
            f"<td>{_esc(s_meta.get('name', domain))}</td>"
            f'<td class="num">{_esc(_fmt_int(entity_count))}</td>'
            f'<td class="num">{_esc(_fmt_int(m_meta.get("bridge_rows")))}</td>'
            f"<td><code>{_esc(target_file)}</code></td>"
            f"<td>{_licence_badge(licence)}</td>"
            "</tr>"
        )

    replacements = {
        "{{PAGES_URL}}": _esc(pages_url),
        "{{REPO_URL}}": _esc(repo_url),
        "{{RELEASE_PAGE_URL}}": _esc(release_page_url),
        "{{RELEASE_TAG_LABEL}}": _esc(resolved_tag),
        "{{RELEASE_DATE}}": _esc(resolved_date),
        "{{BUILT_DATE}}": _esc(built_date),
        "{{CRS}}": _esc(manifest.get("crs") or DATASET_CRS),
        "{{DEFAULT_LICENCE}}": _esc(manifest.get("licence") or DEFAULT_DATA_LICENCE),
        "{{VICE_COUNTY_LICENCE}}": _esc(VICE_COUNTY_LICENCE),
        "{{DUCKDB_VERSION}}": _esc(versions.get("duckdb") or "—"),
        "{{TERRIO_VERSION}}": _esc(versions.get("terrio") or "—"),
        "{{TOTAL_GRID_TILES}}": _esc(_fmt_int(total_tiles)),
        "{{DOMAIN_COUNT}}": _esc(_fmt_int(len(domain_keys))),
        "{{TOTAL_ENTITIES}}": _esc(_fmt_int(total_entities)),
        "{{HF_REPO_URL}}": _esc(hf_repo_url),
        "{{HF_VC_REPO_URL}}": _esc(hf_vc_repo_url),
        "{{HF_VC_REPO_ID}}": _esc(hf_vc_repo),
        "{{HF_RESOLVE_BASE}}": _esc(hf_resolve_base),
        "{{GITHUB_DOWNLOAD_BASE}}": _esc(github_download_base),
        "{{GRID_ROWS}}": "\n".join(grid_rows),
        "{{SUPPORTING_ROWS}}": "\n".join(supporting_rows),
        "{{DOMAIN_ROWS}}": "\n".join(domain_rows),
    }

    rendered = template
    for token, value in replacements.items():
        rendered = rendered.replace(token, value)

    leftover = sorted(set(PLACEHOLDER_RE.findall(rendered)))
    if leftover:
        raise ValueError(f"Unreplaced template placeholders: {', '.join(leftover)}")
    return rendered


def assemble_site(
    *,
    out_dir: Path = DEFAULT_OUT_DIR,
    site_dir: Path = DEFAULT_SITE_DIR,
    template_path: Path = DEFAULT_TEMPLATE,
    manifest_path: Path = DEFAULT_MANIFEST,
    snapshots_path: Path = DEFAULT_SNAPSHOTS,
    llms_path: Path = DEFAULT_LLMS,
    assets_dir: Path = DEFAULT_ASSETS_DIR,
    release_tag: str | None = None,
    release_date: str | None = None,
) -> Path:
    """Render index.html and assemble static Pages assets into out_dir."""
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    snapshots = json.loads(snapshots_path.read_text(encoding="utf-8"))
    template = template_path.read_text(encoding="utf-8")

    html_out = render_site_html(
        template=template,
        manifest=manifest,
        snapshots=snapshots,
        release_tag=release_tag,
        release_date=release_date,
    )

    out_dir.mkdir(parents=True, exist_ok=True)
    atomic_write_text(out_dir / "index.html", html_out)
    for asset_name in ("styles.css", "theme.js"):
        shutil.copy2(site_dir / asset_name, out_dir / asset_name)
    # Copy only llms.txt (single source of truth; skip llms-full.txt per ADR-0004).
    shutil.copy2(llms_path, out_dir / "llms.txt")

    out_assets = out_dir / "assets"
    if out_assets.exists():
        shutil.rmtree(out_assets)
    out_assets.mkdir(parents=True, exist_ok=True)
    for svg in sorted(assets_dir.glob("*.svg")):
        shutil.copy2(svg, out_assets / svg.name)

    (out_dir / ".nojekyll").touch()
    return out_dir / "index.html"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build the OSGB Grids Plus GitHub Pages site.")
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument("--site-dir", type=Path, default=DEFAULT_SITE_DIR)
    parser.add_argument("--template", type=Path, default=DEFAULT_TEMPLATE)
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--snapshots", type=Path, default=DEFAULT_SNAPSHOTS)
    parser.add_argument("--llms", type=Path, default=DEFAULT_LLMS)
    parser.add_argument("--assets-dir", type=Path, default=DEFAULT_ASSETS_DIR)
    parser.add_argument("--release-tag", default=None)
    parser.add_argument("--release-date", default=None)
    args = parser.parse_args(argv)

    index_path = assemble_site(
        out_dir=args.out_dir,
        site_dir=args.site_dir,
        template_path=args.template,
        manifest_path=args.manifest,
        snapshots_path=args.snapshots,
        llms_path=args.llms,
        assets_dir=args.assets_dir,
        release_tag=args.release_tag,
        release_date=args.release_date,
    )
    print(f"Built {index_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
