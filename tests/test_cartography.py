"""Tests for zero-dependency DuckDB-to-SVG cartography generator."""

from __future__ import annotations

import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path

import pytest

import build_cartography
import build_grids

DINTY_ALPHABET = "ABCDEFGHIJKLMNPQRSTUVWXYZ"
SVG_NS = "{http://www.w3.org/2000/svg}"


def _write_synthetic_cartography_inputs(tmp_path: Path) -> tuple[Path, Path]:
    dist_dir = tmp_path / "dist"
    dist_dir.mkdir(parents=True, exist_ok=True)
    country_parquet = tmp_path / "country.parquet"

    con = build_grids.open_duckdb()
    try:
        # 10km x 5km onshore Wales polygon covering northern half of SS48 (area = 50 km^2)
        con.execute(f"""
            COPY (
                SELECT
                    'W92000004' AS entity_code,
                    'Wales' AS entity_name,
                    ST_SetCRS(ST_MakeEnvelope(240000, 185000, 250000, 190000), 'EPSG:27700') AS geometry
            ) TO '{country_parquet}' (FORMAT PARQUET)
        """)

        con.execute(f"""
            COPY (
                SELECT
                    'SS' AS bng_ref,
                    'SS' AS tile_100km,
                    CAST(NULL AS VARCHAR) AS tile_10km,
                    FALSE AS england,
                    TRUE AS wales,
                    FALSE AS scotland,
                    ST_SetCRS(ST_MakeEnvelope(200000, 100000, 300000, 200000), 'EPSG:27700') AS geometry
            ) TO '{dist_dir / "bng_grid_100km.parquet"}' (FORMAT PARQUET)
        """)

        con.execute(f"""
            COPY (
                SELECT
                    'SS48' AS bng_ref,
                    'SS' AS tile_100km,
                    'SS48' AS tile_10km,
                    FALSE AS england,
                    TRUE AS wales,
                    FALSE AS scotland,
                    ST_SetCRS(ST_MakeEnvelope(240000, 180000, 250000, 190000), 'EPSG:27700') AS geometry
            ) TO '{dist_dir / "bng_grid_10km.parquet"}' (FORMAT PARQUET)
        """)

        con.execute(f"""
            COPY (
                SELECT
                    bng_2km(240000 + dx, 180000 + dy) AS bng_ref,
                    'SS' AS tile_100km,
                    'SS48' AS tile_10km,
                    FALSE AS england,
                    TRUE AS wales,
                    FALSE AS scotland,
                    ST_SetCRS(
                        ST_MakeEnvelope(240000 + dx, 180000 + dy, 242000 + dx, 182000 + dy),
                        'EPSG:27700'
                    ) AS geometry
                FROM generate_series(0, 8000, 2000) AS gx(dx)
                CROSS JOIN generate_series(0, 8000, 2000) AS gy(dy)
            ) TO '{dist_dir / "bng_grid_2km.parquet"}' (FORMAT PARQUET)
        """)

        con.execute(f"""
            COPY (
                SELECT
                    bng_1km(240000 + dx, 180000 + dy) AS bng_ref,
                    'SS' AS tile_100km,
                    'SS48' AS tile_10km,
                    FALSE AS england,
                    TRUE AS wales,
                    FALSE AS scotland,
                    ST_SetCRS(
                        ST_MakeEnvelope(240000 + dx, 180000 + dy, 241000 + dx, 181000 + dy),
                        'EPSG:27700'
                    ) AS geometry
                FROM generate_series(0, 9000, 1000) AS gx(dx)
                CROSS JOIN generate_series(0, 9000, 1000) AS gy(dy)
            ) TO '{dist_dir / "bng_grid_1km.parquet"}' (FORMAT PARQUET)
        """)

        con.execute(f"""
            COPY (
                SELECT
                    'SS48' AS bng_ref,
                    '10km' AS resolution,
                    'national_park' AS domain,
                    'Peak District' AS entity_name,
                    75.0 AS coverage_pct
            ) TO '{dist_dir / "bng_admin_bridge.parquet"}' (FORMAT PARQUET)
        """)
    finally:
        con.close()

    return dist_dir, country_parquet


def _parse_valid_svg(svg_path: Path) -> ET.Element:
    assert svg_path.exists()
    size = svg_path.stat().st_size
    assert 1_000 < size < build_cartography.MAX_SVG_BYTES, (
        f"{svg_path.name} size {size} bytes out of budget"
    )
    root = ET.fromstring(svg_path.read_text())
    assert root.tag == f"{SVG_NS}svg"
    assert root.attrib.get("viewBox")
    desc = root.find(f".//{SVG_NS}desc[@id='desc']")
    assert desc is not None and (desc.text or "").strip()
    paths = [el.attrib.get("d", "") for el in root.findall(f".//{SVG_NS}path")]
    assert paths and all(d.strip() for d in paths)
    return root


def test_build_cartography_generates_valid_svgs_on_synthetic_data(tmp_path: Path) -> None:
    dist_dir, country_parquet = _write_synthetic_cartography_inputs(tmp_path)
    out_dir = tmp_path / "assets"

    before = datetime.now(timezone.utc)
    build_cartography.main(
        [
            "--output-dir",
            str(out_dir),
            "--dist-dir",
            str(dist_dir),
            "--country-parquet",
            str(country_parquet),
            "--hectad",
            "SS48",
        ]
    )
    after = datetime.now(timezone.utc)
    allowed_years = {before.year, after.year}

    overview_root = _parse_valid_svg(out_dir / "gb_overview.svg")
    assert overview_root.find(".//*[@id='extent-12nm']") is not None
    assert overview_root.find(".//*[@id='countries']") is not None
    assert overview_root.find(".//*[@id='grid-100km']") is not None
    overview_texts = {(el.text or "").strip() for el in overview_root.findall(f".//{SVG_NS}text")}
    assert "SS" in overview_texts
    assert any("1 × 100 km Grid Tiles · 1 hectads" in t for t in overview_texts)

    inset_root = _parse_valid_svg(out_dir / "coastal_hectad_inset.svg")
    assert inset_root.find(".//*[@id='tiles-1km']") is not None
    assert inset_root.find(".//*[@id='tetrads-2km']") is not None
    tetrad_labels = {
        (el.text or "").strip()
        for el in inset_root.findall(f".//{SVG_NS}text")
        if "tetrad-label" in el.attrib.get("class", "")
    }
    assert tetrad_labels == set(DINTY_ALPHABET)
    assert "O" not in tetrad_labels
    assert any("SS48" in (el.text or "") for el in inset_root.findall(f".//{SVG_NS}text"))

    bridge_root = _parse_valid_svg(out_dir / "national_parks_bridge.svg")
    assert bridge_root.find(".//*[@id='national-parks-10km']") is not None
    assert bridge_root.find(".//*[@id='peak-district-10km']") is not None
    bridge_texts = {(el.text or "").strip() for el in bridge_root.findall(f".//{SVG_NS}text")}
    assert any("1 squares ≥10% in a national park (1 in Peak District)" in t for t in bridge_texts)

    for root in (overview_root, inset_root, bridge_root):
        attr_texts = [
            (el.text or "").strip()
            for el in root.findall(f".//{SVG_NS}text")
            if el.attrib.get("class") == "attr"
        ]
        assert len(attr_texts) == 1
        assert any(
            f"© Crown copyright {year} (OGL v3.0)." in attr_texts[0] for year in allowed_years
        )


def test_optimise_svgs_invokes_exact_pinned_svgo_version(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    svg_path = tmp_path / "sample.svg"
    svg_path.write_text("<svg xmlns='http://www.w3.org/2000/svg'/>\n", encoding="utf-8")
    captured: dict[str, object] = {}

    def fake_run(cmd: list[str], *, check: bool) -> None:
        captured["cmd"] = cmd
        captured["check"] = check
        cfg_idx = cmd.index("--config") + 1
        captured["config"] = Path(cmd[cfg_idx]).read_text(encoding="utf-8")

    monkeypatch.setattr(build_cartography.shutil, "which", lambda name: "/usr/bin/npx")
    monkeypatch.setattr(build_cartography.subprocess, "run", fake_run)

    build_cartography._optimise_svgs([svg_path])

    cmd = captured["cmd"]
    assert isinstance(cmd, list)
    assert captured["check"] is True
    assert cmd[:2] == ["/usr/bin/npx", "--yes"]
    assert cmd[2] == build_cartography.SVGO_PACKAGE
    assert cmd[-1] == str(svg_path)
    config = str(captured["config"])
    for override in (
        "cleanupIds: false",
        "removeDesc: false",
        "inlineStyles: false",
        "collapseGroups: false",
    ):
        assert override in config


def test_build_cartography_derives_footer_year_from_built_at(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dist_dir, country_parquet = _write_synthetic_cartography_inputs(tmp_path)
    out_dir = tmp_path / "assets"
    monkeypatch.setattr(build_cartography.shutil, "which", lambda _name: None)

    args_2027 = [
        "--output-dir",
        str(out_dir),
        "--dist-dir",
        str(dist_dir),
        "--country-parquet",
        str(country_parquet),
        "--hectad",
        "SS48",
        "--built-at",
        "2027-02-01T00:00:00Z",
    ]
    build_cartography.main(args_2027)

    svg_names = ("gb_overview.svg", "coastal_hectad_inset.svg", "national_parks_bridge.svg")
    first_bytes: dict[str, bytes] = {}
    for name in svg_names:
        svg_path = out_dir / name
        root = _parse_valid_svg(svg_path)
        attr_texts = [
            (el.text or "").strip()
            for el in root.findall(f".//{SVG_NS}text")
            if el.attrib.get("class") == "attr"
        ]
        assert len(attr_texts) == 1
        assert "© Crown copyright 2027 (OGL v3.0)." in attr_texts[0]
        assert "2026" not in attr_texts[0]
        first_bytes[name] = svg_path.read_bytes()

    build_cartography.main(args_2027)
    for name in svg_names:
        assert (out_dir / name).read_bytes() == first_bytes[name]

    # UTC offset crossing into 2028 must derive 2028.
    build_cartography.main(
        [
            "--output-dir",
            str(out_dir),
            "--dist-dir",
            str(dist_dir),
            "--country-parquet",
            str(country_parquet),
            "--hectad",
            "SS48",
            "--built-at",
            "2027-12-31T23:30:00-02:00",
        ]
    )
    for name in svg_names:
        text = (out_dir / name).read_text(encoding="utf-8")
        assert "© Crown copyright 2028 (OGL v3.0)." in text


def test_committed_cartography_assets_are_valid_and_under_100kb() -> None:
    assets_dir = Path("docs/assets")
    overview_root = _parse_valid_svg(assets_dir / "gb_overview.svg")
    overview_texts = {(el.text or "").strip() for el in overview_root.findall(f".//{SVG_NS}text")}
    assert {"TQ", "SS", "HP"} <= overview_texts

    inset_root = _parse_valid_svg(assets_dir / "coastal_hectad_inset.svg")
    tetrad_labels = {
        (el.text or "").strip()
        for el in inset_root.findall(f".//{SVG_NS}text")
        if "tetrad-label" in el.attrib.get("class", "")
    }
    assert tetrad_labels == set(DINTY_ALPHABET)
    assert "O" not in tetrad_labels

    bridge_root = _parse_valid_svg(assets_dir / "national_parks_bridge.svg")
    assert bridge_root.find(".//*[@id='peak-district-10km']") is not None


def test_verify_pipeline_check_cartography_outputs_checks_bridge_svg(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    import shutil

    import verify_pipeline
    from pipeline_common import WorkspacePaths

    _dist_dir, country_parquet = _write_synthetic_cartography_inputs(tmp_path)
    workspace = WorkspacePaths(tmp_path)
    workspace.country_boundaries_cache.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(country_parquet, workspace.country_boundaries_cache)

    con = verify_pipeline.open_duckdb()
    try:
        verify_pipeline.check_cartography_outputs(con, workspace)
        out = capsys.readouterr().out
        assert "national_parks_bridge" in out

        def _write_oversized(_con, _dist, _country, output_path: Path, **_kw) -> Path:
            padding = "x" * build_cartography.MAX_SVG_BYTES
            output_path.write_text(
                f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 10 10"><!-- {padding} --></svg>\n'
            )
            return output_path

        monkeypatch.setattr(build_cartography, "generate_national_parks_bridge", _write_oversized)
        with pytest.raises(AssertionError, match=r"national_parks_bridge\.svg.*outside budget"):
            verify_pipeline.check_cartography_outputs(con, workspace)

        def _write_malformed(_con, _dist, _country, output_path: Path, **_kw) -> Path:
            output_path.write_text("<svg viewBox='0 0 10 10'>" + (" " * 1_100))
            return output_path

        monkeypatch.setattr(build_cartography, "generate_national_parks_bridge", _write_malformed)
        with pytest.raises(AssertionError, match=r"national_parks_bridge\.svg.*invalid XML"):
            verify_pipeline.check_cartography_outputs(con, workspace)

        def _write_missing_viewbox(_con, _dist, _country, output_path: Path, **_kw) -> Path:
            output_path.write_text(
                '<svg xmlns="http://www.w3.org/2000/svg">' + (" " * 1_100) + "</svg>\n"
            )
            return output_path

        monkeypatch.setattr(
            build_cartography, "generate_national_parks_bridge", _write_missing_viewbox
        )
        with pytest.raises(AssertionError, match=r"national_parks_bridge\.svg.*missing viewBox"):
            verify_pipeline.check_cartography_outputs(con, workspace)
    finally:
        con.close()


def test_build_cartography_svgo_and_budget_failures_preserve_prior_svgs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess

    dist_dir, country_parquet = _write_synthetic_cartography_inputs(tmp_path)
    out_dir = tmp_path / "assets"
    monkeypatch.setattr(build_cartography.shutil, "which", lambda _name: None)

    base_args = [
        "--output-dir",
        str(out_dir),
        "--dist-dir",
        str(dist_dir),
        "--country-parquet",
        str(country_parquet),
        "--hectad",
        "SS48",
    ]
    build_cartography.main([*base_args, "--built-at", "2026-06-01T00:00:00Z"])
    svg_names = ("gb_overview.svg", "coastal_hectad_inset.svg", "national_parks_bridge.svg")
    prior_bytes = {name: (out_dir / name).read_bytes() for name in svg_names}

    # 1. SVGO failure leaves prior valid SVGs untouched and cleans up staging dir.
    monkeypatch.setattr(build_cartography.shutil, "which", lambda _name: "/usr/bin/npx")

    def _failing_svgo(cmd: list[str], *, check: bool) -> None:
        svg_arg = Path(cmd[-1])
        assert svg_arg.parent != out_dir
        svg_arg.write_text("CORRUPT-PARTIAL-SVG")
        raise subprocess.CalledProcessError(1, cmd)

    monkeypatch.setattr(build_cartography.subprocess, "run", _failing_svgo)
    with pytest.raises(subprocess.CalledProcessError):
        build_cartography.main([*base_args, "--built-at", "2028-01-01T00:00:00Z"])
    assert {name: (out_dir / name).read_bytes() for name in svg_names} == prior_bytes
    assert sorted(p.name for p in out_dir.iterdir()) == sorted(svg_names)

    # 2. Budget failure leaves prior valid SVGs untouched and cleans up staging dir.
    monkeypatch.setattr(build_cartography.shutil, "which", lambda _name: None)
    monkeypatch.setattr(build_cartography, "MAX_SVG_BYTES", 10)
    with pytest.raises(ValueError, match="exceeded 10 byte budget"):
        build_cartography.main([*base_args, "--built-at", "2028-01-01T00:00:00Z"])
    assert {name: (out_dir / name).read_bytes() for name in svg_names} == prior_bytes
    assert sorted(p.name for p in out_dir.iterdir()) == sorted(svg_names)


def test_generate_national_overview_failed_write_preserves_prior_svg(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dist_dir, country_parquet = _write_synthetic_cartography_inputs(tmp_path)
    out_dir = tmp_path / "assets"
    out_dir.mkdir()
    target_svg = out_dir / "gb_overview.svg"
    target_svg.write_text("<svg>PRIOR</svg>\n")

    real_replace = Path.replace

    def _fail_svg_replace(self: Path, target: Path) -> Path:
        if target == target_svg:
            raise OSError("simulated svg replace failure")
        return real_replace(self, target)

    monkeypatch.setattr(Path, "replace", _fail_svg_replace)

    con = build_grids.open_duckdb()
    try:
        with pytest.raises(OSError, match="simulated svg replace failure"):
            build_cartography.generate_national_overview(con, dist_dir, country_parquet, target_svg)
    finally:
        con.close()

    assert target_svg.read_text() == "<svg>PRIOR</svg>\n"
    assert [p for p in out_dir.iterdir() if ".tmp" in p.name] == []
