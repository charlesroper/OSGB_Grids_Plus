"""Tests for zero-dependency DuckDB-to-SVG cartography generator."""

from __future__ import annotations

import xml.etree.ElementTree as ET
from pathlib import Path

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
    assert 0 < size < 100_000, f"{svg_path.name} size {size} bytes out of budget"
    root = ET.fromstring(svg_path.read_text())
    assert root.tag == f"{SVG_NS}svg"
    assert root.attrib.get("viewBox")
    paths = [el.attrib.get("d", "") for el in root.findall(f".//{SVG_NS}path")]
    assert paths and all(d.strip() for d in paths)
    return root


def test_build_cartography_generates_valid_svgs_on_synthetic_data(tmp_path: Path) -> None:
    dist_dir, country_parquet = _write_synthetic_cartography_inputs(tmp_path)
    out_dir = tmp_path / "assets"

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

    overview_root = _parse_valid_svg(out_dir / "gb_overview.svg")
    overview_texts = {(el.text or "").strip() for el in overview_root.findall(f".//{SVG_NS}text")}
    assert "SS" in overview_texts
    assert any("1 × 100 km Grid Tiles · 1 hectads" in t for t in overview_texts)

    inset_root = _parse_valid_svg(out_dir / "coastal_hectad_inset.svg")
    tetrad_labels = {
        (el.text or "").strip()
        for el in inset_root.findall(f".//{SVG_NS}text")
        if "tetrad-label" in el.attrib.get("class", "")
    }
    assert tetrad_labels == set(DINTY_ALPHABET)
    assert "O" not in tetrad_labels
    assert any("SS48" in (el.text or "") for el in inset_root.findall(f".//{SVG_NS}text"))

    bridge_root = _parse_valid_svg(out_dir / "national_parks_bridge.svg")
    bridge_texts = {(el.text or "").strip() for el in bridge_root.findall(f".//{SVG_NS}text")}
    assert any("1 squares ≥50% in a national park (1 in Peak District)" in t for t in bridge_texts)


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
