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

from pipeline_common import (
    BRIDGE_ASSET_NAME,
    DATASET_CRS,
    DEFAULT_DATA_LICENCE,
    DEFAULT_HF_REPO,
    DEFAULT_HF_VICE_COUNTY_REPO,
    DEFAULT_REPO,
    GRID_LAYER_ORDER,
    LATEST_DOWNLOAD_URL,
    LATEST_RELEASE_TAG,
    VICE_COUNTY_BRIDGE_ASSET_NAME,
    VICE_COUNTY_LICENCE,
    atomic_write_text,
    fmt_bytes,
    fmt_int,
    spdx_licence,
    target_bridge_file,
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
        BRIDGE_ASSET_NAME,
        "Boundary lookup table (six OGL-UK-3.0 boundary sets)",
        f"{DEFAULT_DATA_LICENCE} + OGL-UK-3.0",
        "permissive",
    ),
    (
        "bng_admin_bridge_vice_county",
        VICE_COUNTY_BRIDGE_ASSET_NAME,
        "Boundary lookup table: Watsonian vice-counties (GeoParquet only)",
        VICE_COUNTY_LICENCE,
        "vice_county",
    ),
    (
        "bng_entities",
        "bng_entities.parquet",
        "List of all boundary areas across all seven sets, with licence notes",
        DEFAULT_DATA_LICENCE,
        "permissive",
    ),
    (
        "osgb_grids_gpkg",
        "osgb_grids.gpkg",
        "All-in-one GeoPackage (seven grid layers plus the main lookup table)",
        f"{DEFAULT_DATA_LICENCE} + OGL-UK-3.0",
        "github_only",
    ),
)


def _esc(value: object) -> str:
    return html.escape(str(value), quote=True)


def _as_int(value: object) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return None


def _licence_badge(licence: str) -> str:
    if licence == VICE_COUNTY_LICENCE:
        cls = "licence-tag licence-tag--gpl"
    elif "OGL-UK-3.0" in licence:
        cls = "licence-tag licence-tag--ogl"
    else:
        cls = "licence-tag licence-tag--cc"
    return f'<span class="{cls}">{_esc(licence)}</span>'


def _fmt_size(entry: dict[str, Any]) -> str:
    size = _as_int(entry.get("size_bytes"))
    return fmt_bytes(size) if size is not None else "—"


def _date_only(raw: str | None) -> str:
    if not raw:
        return "—"
    return raw.strip()[:10] or "—"


def _resolve_release_urls(
    *,
    repo: str,
    manifest: dict[str, Any],
    release_tag: str | None,
) -> tuple[str, str, str]:
    resolved_tag = (release_tag or "").strip() or str(
        manifest.get("release_tag") or LATEST_RELEASE_TAG
    )
    repo_url = f"https://github.com/{repo}"
    if resolved_tag == LATEST_RELEASE_TAG:
        release_page_url = f"{repo_url}/releases/latest"
        manifest_dl = str(manifest.get("download_url") or "")
        if repo == DEFAULT_REPO and manifest_dl:
            github_download_base = manifest_dl.rstrip("/") + "/"
        elif repo == DEFAULT_REPO:
            github_download_base = LATEST_DOWNLOAD_URL
        else:
            github_download_base = f"{repo_url}/releases/latest/download/"
    else:
        release_page_url = f"{repo_url}/releases/tag/{resolved_tag}"
        github_download_base = f"{repo_url}/releases/download/{resolved_tag}/"
    return resolved_tag, release_page_url, github_download_base


def render_site_html(
    *,
    template: str,
    manifest: dict[str, Any],
    snapshots: dict[str, Any],
    repo: str = DEFAULT_REPO,
    release_tag: str | None = None,
    release_date: str | None = None,
) -> str:
    """Render the static landing page HTML with live stats from manifest and snapshot JSON."""
    outputs = manifest.get("outputs", {})
    enrich_domains = manifest.get("enrichments", {}).get("domains", {})
    snap_domains = snapshots.get("domains", {})
    versions = manifest.get("versions", {})

    resolved_tag, release_page_url, github_download_base = _resolve_release_urls(
        repo=repo,
        manifest=manifest,
        release_tag=release_tag,
    )
    repo_url = f"https://github.com/{repo}"
    hf_repo_url = f"https://huggingface.co/datasets/{DEFAULT_HF_REPO}"
    hf_vc_repo_url = f"https://huggingface.co/datasets/{DEFAULT_HF_VICE_COUNTY_REPO}"
    hf_resolve_base = f"{hf_repo_url}/resolve/main"
    hf_vc_resolve_base = f"{hf_vc_repo_url}/resolve/main"

    built_date = _date_only(str(manifest.get("built_at") or ""))
    resolved_date = _date_only(release_date) if release_date else built_date

    grid_rows: list[str] = []
    total_tiles = 0
    for layer in GRID_LAYER_ORDER:
        tile_size, naming_rule, example_ref = GRID_LAYER_META[layer]
        entry = outputs.get(layer, {})
        rows = _as_int(entry.get("rows"))
        if rows is not None:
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
            f'<td class="num">{_esc(fmt_int(rows))}</td>'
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
            f'<td class="num">{_esc(fmt_int(_as_int(entry.get("rows"))))}</td>'
            f'<td class="num">{_esc(_fmt_size(entry))}</td>'
            f"<td>{_licence_badge(licence)}</td>"
            f'<td><span class="asset-links"><a class="govuk-link" href="{gh_url}">GitHub</a>'
            f"{mirror_html}</span></td>"
            "</tr>"
        )

    domain_keys = list(dict.fromkeys([*enrich_domains.keys(), *snap_domains.keys()]))
    domain_rows: list[str] = []
    total_entities = 0
    for domain in domain_keys:
        m_meta = enrich_domains.get(domain, {})
        s_meta = snap_domains.get(domain, {})
        entity_count = _as_int(s_meta.get("entity_count"))
        if entity_count is not None:
            total_entities += entity_count
        licence = spdx_licence(str(s_meta.get("licence") or "—"))
        target_file = target_bridge_file(domain)
        domain_rows.append(
            "              <tr>"
            f"<td><code>{_esc(domain)}</code></td>"
            f"<td>{_esc(s_meta.get('name', domain))}</td>"
            f'<td class="num">{_esc(fmt_int(entity_count))}</td>'
            f'<td class="num">{_esc(fmt_int(_as_int(m_meta.get("bridge_rows"))))}</td>'
            f"<td><code>{_esc(target_file)}</code></td>"
            f"<td>{_licence_badge(licence)}</td>"
            "</tr>"
        )

    replacements = {
        "{{PAGES_URL}}": _esc(DEFAULT_PAGES_URL),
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
        "{{TOTAL_GRID_TILES}}": _esc(fmt_int(total_tiles)),
        "{{DOMAIN_COUNT}}": _esc(fmt_int(len(domain_keys))),
        "{{TOTAL_ENTITIES}}": _esc(fmt_int(total_entities)),
        "{{HF_REPO_URL}}": _esc(hf_repo_url),
        "{{HF_VC_REPO_URL}}": _esc(hf_vc_repo_url),
        "{{HF_VC_REPO_ID}}": _esc(DEFAULT_HF_VICE_COUNTY_REPO),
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
    for asset_name in ("styles.css", "theme.js", "osgb_grids_plus_10km.geolibre.json"):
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
