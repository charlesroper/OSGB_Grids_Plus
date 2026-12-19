"""Unit tests for the GitHub Pages site builder, CSS contrast tokens, and workflow."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
SITE_DIR = REPO_ROOT / "site"
STYLES_CSS = SITE_DIR / "styles.css"
PAGES_YML = REPO_ROOT / ".github" / "workflows" / "pages.yml"

TOKEN_RE = re.compile(
    r"--([a-z0-9-]+):\s*light-dark\(\s*(#[0-9a-fA-F]{6})\s*,\s*(#[0-9a-fA-F]{6})\s*\)"
)
SURFACES = ("bg", "surface", "surface-alt")
PILLS = ("live", "alternative", "unverified")
TEXT_PAIRS = (
    [(fg, bg) for fg in ("text", "text-muted", "link", "heading") for bg in SURFACES]
    + [
        ("header-text", "header-bg"),
        ("header-muted", "header-bg"),
        ("footer-text", "footer-bg"),
        ("footer-link", "footer-bg"),
        ("button-text", "button-bg"),
        ("button-secondary-text", "button-secondary-bg"),
    ]
    + [(f"pill-{p}-text", f"pill-{p}-bg") for p in PILLS]
)
NON_TEXT_PAIRS = (
    [("border", bg) for bg in SURFACES]
    + [("accent", "surface")]
    + [("focus", bg) for bg in SURFACES]
    + [("focus-inverse", "header-bg"), ("focus-inverse", "footer-bg")]
    + [(f"pill-{p}-dot", f"pill-{p}-bg") for p in PILLS]
)


def _load_real_metadata() -> tuple[dict, dict]:
    manifest = json.loads((REPO_ROOT / "manifest.json").read_text(encoding="utf-8"))
    snapshots = json.loads((REPO_ROOT / "enrichment_snapshots.json").read_text(encoding="utf-8"))
    return manifest, snapshots


def _luminance(hex_colour: str) -> float:
    channels = [int(hex_colour[i : i + 2], 16) / 255 for i in (1, 3, 5)]
    linear = [c / 12.92 if c <= 0.03928 else ((c + 0.055) / 1.055) ** 2.4 for c in channels]
    return 0.2126 * linear[0] + 0.7152 * linear[1] + 0.0722 * linear[2]


def _contrast(first: str, second: str) -> float:
    high, low = sorted((_luminance(first), _luminance(second)), reverse=True)
    return (high + 0.05) / (low + 0.05)


def test_render_site_html_injects_live_manifest_and_snapshot_stats():
    import build_site

    manifest, snapshots = _load_real_metadata()
    template = (SITE_DIR / "index.template.html").read_text(encoding="utf-8")

    html = build_site.render_site_html(
        template=template,
        manifest=manifest,
        snapshots=snapshots,
        release_tag="2026.12.2",
        release_date="2026-12-19",
    )

    assert "{{" not in html and "}}" not in html
    assert "2026.12.2" in html
    assert "releases/tag/2026.12.2" in html
    assert "2026-12-19" in html
    assert "506,866" in html  # sum of all 7 grid layers in manifest.json
    assert "387,715" in html  # bng_grid_1km rows
    assert "1,464,606" in html  # bng_admin_bridge rows
    assert "346,955" in html  # bng_admin_bridge_vice_county rows
    assert "1,057" in html  # bng_entities rows / total entities
    assert "OGL-UK-3.0" in html
    assert "GPL-3.0-only" in html
    assert "OGL v3.0" not in html.split("Open Government Licence v3.0")[0]
    assert "bng_admin_bridge_vice_county.parquet" in html
    assert "charlesroper/osgb-grids-plus/resolve/main/bng_grid_10km.parquet" in html
    assert (
        "charlesroper/osgb-grids-plus-vice-county/resolve/main/bng_admin_bridge_vice_county.parquet"
        in html
    )
    assert "INSTALL httpfs; LOAD httpfs;" in html
    assert "INSTALL spatial; LOAD spatial;" in html
    assert "SET geometry_always_xy = true;" in html
    assert "SET geometry_minimum_shredding_size = 0;" in html


def test_render_site_html_defaults_to_latest_and_escapes_snapshot_strings():
    import build_site

    manifest, snapshots = _load_real_metadata()
    snapshots = json.loads(json.dumps(snapshots))
    snapshots["domains"]["country"]["name"] = '<script>alert("xss")</script>'
    template = (SITE_DIR / "index.template.html").read_text(encoding="utf-8")

    html = build_site.render_site_html(
        template=template,
        manifest=manifest,
        snapshots=snapshots,
    )

    assert "releases/latest" in html
    assert "2026-12-19" in html  # fallback from manifest["built_at"]
    assert "<script>alert" not in html
    assert "&lt;script&gt;alert(&quot;xss&quot;)&lt;/script&gt;" in html


def test_render_site_html_rejects_unreplaced_placeholder():
    import build_site

    manifest, snapshots = _load_real_metadata()
    with pytest.raises(ValueError, match="Unreplaced template placeholders"):
        build_site.render_site_html(
            template="<html><body>{{UNKNOWN_TOKEN}}</body></html>",
            manifest=manifest,
            snapshots=snapshots,
        )


def test_assemble_site_copies_assets_and_skips_llms_full(tmp_path: Path):
    import build_site

    llms_src = tmp_path / "llms.txt"
    llms_src.write_text("# OSGB Grids Plus\n", encoding="utf-8")
    (tmp_path / "llms-full.txt").write_text("should not be copied\n", encoding="utf-8")
    out_dir = tmp_path / "_site"

    exit_code = build_site.main(
        [
            "--out-dir",
            str(out_dir),
            "--llms",
            str(llms_src),
            "--release-tag",
            "2026.12.2",
            "--release-date",
            "2026-12-19",
        ]
    )
    assert exit_code == 0

    assert (out_dir / "index.html").is_file()
    assert (out_dir / "styles.css").is_file()
    assert (out_dir / "theme.js").is_file()
    assert (out_dir / "llms.txt").read_text(encoding="utf-8") == "# OSGB Grids Plus\n"
    assert not (out_dir / "llms-full.txt").exists()
    assert (out_dir / ".nojekyll").is_file()
    assert (out_dir / "assets" / "gb_overview.svg").is_file()
    assert (out_dir / "assets" / "coastal_hectad_inset.svg").is_file()
    assert "2026.12.2" in (out_dir / "index.html").read_text(encoding="utf-8")


def test_contrast_formula_matches_reference_values():
    assert _contrast("#000000", "#ffffff") == pytest.approx(21.0)
    assert _contrast("#777777", "#ffffff") == pytest.approx(4.48, abs=0.01)


@pytest.mark.parametrize("theme", ["light", "dark"])
def test_styles_tokens_meet_wcag_aaa_contrast(theme: str):
    css = STYLES_CSS.read_text(encoding="utf-8")
    assert "@layer govuk, base, components, theme;" in css
    assert "govuk-frontend@5.7.1" in css

    found = TOKEN_RE.findall(css)
    tokens = {name: {"light": light, "dark": dark} for name, light, dark in found}
    needed = {name for pair in TEXT_PAIRS + NON_TEXT_PAIRS for name in pair}
    assert not (needed - set(tokens))

    for fg, bg in TEXT_PAIRS:
        ratio = _contrast(tokens[fg][theme], tokens[bg][theme])
        assert ratio >= 7.0, f"{theme}: {fg} on {bg} is {ratio:.2f}:1"

    for fg, bg in NON_TEXT_PAIRS:
        ratio = _contrast(tokens[fg][theme], tokens[bg][theme])
        assert ratio >= 3.0, f"{theme}: {fg} on {bg} is {ratio:.2f}:1"


def test_pages_workflow_triggers_permissions_and_steps():
    text = PAGES_YML.read_text(encoding="utf-8")
    parsed = yaml.safe_load(text)

    # PyYAML parses bare `on:` as boolean True.
    triggers = parsed[True]
    assert triggers["push"]["branches"] == ["main"]
    assert "workflow_dispatch" in triggers
    assert triggers["workflow_run"]["workflows"] == ["CalVer Dataset Release"]
    assert triggers["workflow_run"]["types"] == ["completed"]

    assert parsed["permissions"] == {
        "contents": "read",
        "pages": "write",
        "id-token": "write",
    }
    build_job = parsed["jobs"]["build"]
    assert "conclusion == 'success'" in build_job["if"]
    assert "build_site.py" in text
    assert "actions/upload-pages-artifact@" in text
    deploy_job = parsed["jobs"]["deploy"]
    assert deploy_job["needs"] == "build"
    assert deploy_job["environment"]["name"] == "github-pages"
    assert "actions/deploy-pages@" in text
