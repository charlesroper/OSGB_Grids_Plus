"""Unit tests for the GitHub Pages site builder, CSS contrast tokens, and workflow."""

from __future__ import annotations

import fnmatch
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


def _synthetic_metadata() -> tuple[dict, dict]:
    manifest = {
        "schema_version": "1.0",
        "release_tag": "latest",
        "download_url": "https://github.com/charlesroper/OSGB_Grids_Plus/releases/latest/download/",
        "crs": "EPSG:27700",
        "licence": "CC-BY-4.0",
        "built_at": "2026-05-01T12:00:00+00:00",
        "versions": {"duckdb": "2.0.1", "terrio": "0.14.2"},
        "outputs": {
            "bng_grid_100km": {"rows": 60, "size_bytes": 6165},
            "bng_grid_50km": {"rows": 204, "size_bytes": 8205},
            "bng_grid_20km": {"rows": 1106, "size_bytes": 21059},
            "bng_grid_10km": {"rows": 4130, "size_bytes": 67828},
            "bng_grid_5km": {"rows": 15971, "size_bytes": 222352},
            "bng_grid_2km": {"rows": 97680, "size_bytes": 1372792},
            "bng_grid_1km": {"rows": 1000, "size_bytes": 4977759},
            "osgb_grids_gpkg": {"size_bytes": 308658176},
            "osgb_vice_counties_gpkg": {"size_bytes": 100000000},
            "bng_admin_bridge": {"rows": 12345, "size_bytes": 7766000},
            "bng_admin_bridge_vice_county": {"rows": 6789, "size_bytes": 1988317},
            "bng_entities": {"rows": 114, "size_bytes": 12977},
        },
        "enrichments": {
            "domains": {
                "country": {"bridge_rows": 12345},
                "vice_county": {"bridge_rows": 6789},
            }
        },
    }
    snapshots = {
        "schema_version": "1.0",
        "domains": {
            "country": {"name": "GB Countries", "entity_count": 3, "licence": "OGL v3.0"},
            "vice_county": {
                "name": "Watsonian Vice-Counties",
                "entity_count": 111,
                "licence": "GPL-3.0",
            },
            "snapshot_only": {
                "name": "Snapshot Only Domain",
                "entity_count": 5,
                "licence": "GPL-3.0",
            },
        },
    }
    return manifest, snapshots


def _luminance(hex_colour: str) -> float:
    channels = [int(hex_colour[i : i + 2], 16) / 255 for i in (1, 3, 5)]
    linear = [c / 12.92 if c <= 0.03928 else ((c + 0.055) / 1.055) ** 2.4 for c in channels]
    return 0.2126 * linear[0] + 0.7152 * linear[1] + 0.0722 * linear[2]


def _contrast(first: str, second: str) -> float:
    high, low = sorted((_luminance(first), _luminance(second)), reverse=True)
    return (high + 0.05) / (low + 0.05)


def test_render_site_html_injects_stats_and_keeps_domain_union():
    import build_site

    manifest, snapshots = _synthetic_metadata()
    template = (SITE_DIR / "index.template.html").read_text(encoding="utf-8")

    html = build_site.render_site_html(
        template=template,
        manifest=manifest,
        snapshots=snapshots,
        release_tag="2026.05.2",
        release_date="2026-05-03T10:00:00Z",
    )

    assert "{{" not in html and "}}" not in html
    assert "2026.05.2" in html
    assert "releases/tag/2026.05.2" in html
    assert "2026-05-03" in html
    assert "12,345" in html
    assert "6,789" in html
    assert "OGL-UK-3.0" in html
    assert "GPL-3.0-only" in html
    assert "OGL v3.0" not in html
    assert "Snapshot Only Domain" in html
    # target_bridge_file routes by domain, not licence: snapshot_only maps to permissive bridge.
    assert "<td><code>snapshot_only</code></td><td>Snapshot Only Domain</td>" in html
    assert (
        "<td><code>snapshot_only</code></td><td>Snapshot Only Domain</td>"
        '<td class="num">5</td><td class="num">—</td>'
        "<td><code>bng_admin_bridge.parquet</code></td>" in html
    )
    assert "charlesroper/osgb-grids-plus/resolve/main/bng_grid_10km.parquet" in html
    assert (
        "charlesroper/osgb-grids-plus-vice-county/resolve/main/bng_admin_bridge_vice_county.parquet"
        in html
    )
    assert "osgb_vice_counties.gpkg" in html
    assert "releases/download/2026.05.2/osgb_vice_counties.gpkg" in html
    assert "osgb-grids-plus-vice-county/resolve/main/osgb_vice_counties.gpkg" not in html
    assert "Releases only" in html
    assert (
        "https://web.geolibre.app/?url=https://charlesroper.github.io/OSGB_Grids_Plus/osgb_grids_plus_10km.geolibre.json"
        in html
    )
    assert (
        "https://web.geolibre.app/?data=https://huggingface.co/datasets/charlesroper/osgb-grids-plus/resolve/main/bng_grid_10km.parquet"
        in html
    )
    assert "web.rustgis.app/?data=" not in html
    assert "https://shell.duckdb.org/#queries=v0," in html
    assert "INSTALL httpfs; LOAD httpfs;" in html
    assert "INSTALL spatial; LOAD spatial;" in html
    assert "SET geometry_always_xy = true;" in html
    assert "SET geometry_minimum_shredding_size = 0;" in html


def test_render_site_html_smoke_against_repo_metadata():
    import build_site

    manifest = json.loads((REPO_ROOT / "manifest.json").read_text(encoding="utf-8"))
    snapshots = json.loads((REPO_ROOT / "enrichment_snapshots.json").read_text(encoding="utf-8"))
    template = (SITE_DIR / "index.template.html").read_text(encoding="utf-8")

    html = build_site.render_site_html(
        template=template,
        manifest=manifest,
        snapshots=snapshots,
    )
    assert "{{" not in html and "}}" not in html
    assert "releases/latest" in html
    for domain in snapshots["domains"]:
        assert f"<code>{domain}</code>" in html


def test_render_site_html_custom_repo_latest_and_html_escaping():
    import build_site

    manifest, snapshots = _synthetic_metadata()
    snapshots["domains"]["country"]["name"] = '<script>alert("xss")</script>'
    template = (SITE_DIR / "index.template.html").read_text(encoding="utf-8")

    html = build_site.render_site_html(
        template=template,
        manifest=manifest,
        snapshots=snapshots,
        repo="example/fork",
    )

    assert "https://github.com/example/fork/releases/latest/download/bng_grid_10km.parquet" in html
    assert "https://github.com/charlesroper/OSGB_Grids_Plus/releases/latest/download/" not in html
    assert "2026-05-01" in html  # fallback from manifest["built_at"]
    assert "<script>alert" not in html
    assert "&lt;script&gt;alert(&quot;xss&quot;)&lt;/script&gt;" in html


def test_render_site_html_rejects_unreplaced_placeholder():
    import build_site

    manifest, snapshots = _synthetic_metadata()
    with pytest.raises(ValueError, match="Unreplaced template placeholders"):
        build_site.render_site_html(
            template="<html><body>{{UNKNOWN_TOKEN}}</body></html>",
            manifest=manifest,
            snapshots=snapshots,
        )


def test_cli_main_exercises_all_flags_and_skips_llms_full(tmp_path: Path):
    import build_site

    manifest, snapshots = _synthetic_metadata()
    site_src = tmp_path / "site_src"
    site_src.mkdir()
    (site_src / "styles.css").write_text("/* css */\n", encoding="utf-8")
    (site_src / "theme.js").write_text("// js\n", encoding="utf-8")
    (site_src / "osgb_grids_plus_10km.geolibre.json").write_text("{}", encoding="utf-8")
    template_path = site_src / "custom.html"
    template_path.write_text("<p>{{RELEASE_TAG_LABEL}} {{RELEASE_DATE}}</p>", encoding="utf-8")
    manifest_path = tmp_path / "m.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    snapshots_path = tmp_path / "s.json"
    snapshots_path.write_text(json.dumps(snapshots), encoding="utf-8")
    llms_src = tmp_path / "llms.txt"
    llms_src.write_text("# OSGB Grids Plus\n", encoding="utf-8")
    (tmp_path / "llms-full.txt").write_text("should not be copied\n", encoding="utf-8")
    assets_src = tmp_path / "assets_src"
    assets_src.mkdir()
    (assets_src / "map.svg").write_text("<svg/>", encoding="utf-8")
    out_dir = tmp_path / "_site"

    exit_code = build_site.main(
        [
            "--out-dir",
            str(out_dir),
            "--site-dir",
            str(site_src),
            "--template",
            str(template_path),
            "--manifest",
            str(manifest_path),
            "--snapshots",
            str(snapshots_path),
            "--llms",
            str(llms_src),
            "--assets-dir",
            str(assets_src),
            "--release-tag",
            "2026.05.2",
            "--release-date",
            "2026-05-03",
        ]
    )
    assert exit_code == 0

    assert (out_dir / "index.html").read_text(encoding="utf-8") == "<p>2026.05.2 2026-05-03</p>"
    assert (out_dir / "styles.css").read_text(encoding="utf-8") == "/* css */\n"
    assert (out_dir / "theme.js").read_text(encoding="utf-8") == "// js\n"
    assert (out_dir / "osgb_grids_plus_10km.geolibre.json").read_text(encoding="utf-8") == "{}"
    assert (out_dir / "llms.txt").read_text(encoding="utf-8") == "# OSGB Grids Plus\n"
    assert not (out_dir / "llms-full.txt").exists()
    assert (out_dir / ".nojekyll").is_file()
    assert (out_dir / "assets" / "map.svg").read_text(encoding="utf-8") == "<svg/>"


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


def _push_triggers_pages(changed_files: list[str], paths_ignore: list[str]) -> bool:
    """GitHub Actions skips push when every changed path matches paths-ignore."""
    return any(
        not any(fnmatch.fnmatchcase(path, pattern) for pattern in paths_ignore)
        for path in changed_files
    )


def test_pages_workflow_triggers_permissions_and_steps():
    text = PAGES_YML.read_text(encoding="utf-8")
    parsed = yaml.safe_load(text)

    # PyYAML parses bare `on:` as boolean True.
    triggers = parsed[True]
    assert triggers["push"]["branches"] == ["main"]
    paths_ignore = triggers["push"]["paths-ignore"]
    assert paths_ignore == [
        "manifest.json",
        "enrichment_snapshots.json",
        "datapackage.json",
        "docs/assets/*.svg",
    ]
    assert "workflow_dispatch" in triggers
    assert triggers["workflow_run"]["workflows"] == ["CalVer Dataset Release"]
    assert triggers["workflow_run"]["types"] == ["completed"]

    # Sync-only pushes (every file committed by monthly-boundary-sync.yml) do not trigger push deploy.
    sync_yml = (REPO_ROOT / ".github" / "workflows" / "monthly-boundary-sync.yml").read_text(
        encoding="utf-8"
    )
    sync_git_add = next(line.strip() for line in sync_yml.splitlines() if "git add " in line)
    sync_staged_paths = sync_git_add.removeprefix("git add ").split()
    assert not _push_triggers_pages(sync_staged_paths, paths_ignore)
    assert not _push_triggers_pages(
        [
            "manifest.json",
            "enrichment_snapshots.json",
            "datapackage.json",
            "docs/assets/gb_overview.svg",
            "docs/assets/coastal_hectad_inset.svg",
            "docs/assets/national_parks_bridge.svg",
        ],
        paths_ignore,
    )

    # Site-source pushes still trigger Pages deploy on push.
    for site_file in (
        "site/index.template.html",
        "site/styles.css",
        "site/theme.js",
        "site/osgb_grids_plus_10km.geolibre.json",
        "build_site.py",
        "llms.txt",
    ):
        assert _push_triggers_pages([site_file], paths_ignore), site_file

    assert parsed["permissions"] == {
        "contents": "read",
        "pages": "write",
        "id-token": "write",
    }
    build_job = parsed["jobs"]["build"]
    assert (
        build_job["if"]
        == "github.event_name != 'workflow_run' || github.event.workflow_run.conclusion == 'success'"
    )
    assert "build_site.py" in text
    assert "actions/upload-pages-artifact@" in text
    build_step = next(s for s in build_job["steps"] if s.get("name") == "Build Pages bundle")
    assert "RELEASE_TAG" in build_step["env"]
    assert "RELEASE_DATE" in build_step["env"]
    assert "${{ steps.release-meta.outputs." not in build_step["run"]
    deploy_job = parsed["jobs"]["deploy"]
    assert deploy_job["needs"] == "build"
    assert deploy_job["environment"]["name"] == "github-pages"
    assert "actions/deploy-pages@" in text


def test_shell_duckdb_deep_links_decode_and_parse():
    from urllib.parse import unquote

    import duckdb

    trans = str.maketrans({" ": "-", "-": " ", ";": "~", "~": ";"})
    link_re = re.compile(r"https://shell\.duckdb\.org/#queries=v0,[^\s\"<>]+")
    hf_url_re = re.compile(
        r"https://huggingface\.co/datasets/charlesroper/osgb-grids-plus(?:-vice-county)?/resolve/main/"
    )

    con = duckdb.connect()
    try:
        found = 0
        for doc in (REPO_ROOT / "README.md", SITE_DIR / "index.template.html"):
            text = doc.read_text(encoding="utf-8")
            for match in link_re.findall(text):
                # Strip Markdown link closing paren/punctuation (SQL ends with `~`, encoded `;`).
                match = match.split("~", 1)[0] + "~"
                found += 1
                encoded = match.split("queries=v0,", 1)[1]
                sql = unquote(encoded).translate(trans)
                assert hf_url_re.search(sql), f"{doc.name}: missing HF CORS URL in {sql}"
                parsed_json = con.execute("SELECT json_serialize_sql(?)", [sql]).fetchone()
                assert parsed_json is not None
                payload = json.loads(parsed_json[0])
                assert not payload.get("error"), f"{doc.name}: SQL parse error: {payload}"
                assert len(payload.get("statements", [])) == 1
        assert found == 4
    finally:
        con.close()


def test_geolibre_project_json_is_valid_and_secret_free():
    project_path = SITE_DIR / "osgb_grids_plus_10km.geolibre.json"
    raw = project_path.read_text(encoding="utf-8")
    data = json.loads(raw)

    assert data.get("layers"), "Expected at least one layer in GeoLibre project"
    assert "huggingface.co/datasets/charlesroper/osgb-grids-plus/resolve/main/" in raw
    geocoding = data.get("preferences", {}).get("geocoding", {})
    assert geocoding.get("apiKeys", {}) == {}, "GeoLibre project must not embed API keys"
