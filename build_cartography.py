#!/usr/bin/env -S uv run
# /// script
# requires-python = ">=3.11"
# dependencies = [
#     "duckdb>=2.0.0",
# ]
# ///
"""Zero-dependency DuckDB-to-SVG cartography generator for OSGB Grids Plus."""

from __future__ import annotations

import argparse
import contextlib
import html
import time
from pathlib import Path

import duckdb

DIST_DIR = Path("dist")
COUNTRY_PARQUET = Path("data/cache/enrichments/country.parquet")
OUTPUT_DIR = Path("docs/assets")
DEFAULT_HECTAD = "SS48"
MAX_SVG_BYTES = 100_000


def open_duckdb() -> duckdb.DuckDBPyConnection:
    """Open DuckDB 2 with spatial extension and mandatory geometry pragmas."""
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial;")
    con.execute("SET geometry_always_xy = true;")
    con.execute("SET geometry_minimum_shredding_size = 0;")
    return con


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate <100 KB National Overview and Coastal Hectad Inset SVGs via DuckDB ST_AsSVG."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=OUTPUT_DIR,
        help="Directory to write SVG outputs (default: docs/assets).",
    )
    parser.add_argument(
        "--dist-dir",
        type=Path,
        default=DIST_DIR,
        help="Directory containing generated bng_grid_*.parquet layers (default: dist).",
    )
    parser.add_argument(
        "--country-parquet",
        type=Path,
        default=COUNTRY_PARQUET,
        help="Path to intact country GeoParquet (default: data/cache/enrichments/country.parquet).",
    )
    parser.add_argument(
        "--hectad",
        default=DEFAULT_HECTAD,
        help=f"10km BNG hectad reference for the coastal inset (default: {DEFAULT_HECTAD}).",
    )
    return parser.parse_args(argv)


def _require_inputs(*paths: Path) -> None:
    missing = [str(p) for p in paths if not p.exists()]
    if missing:
        raise FileNotFoundError(f"Missing required cartography input(s): {', '.join(missing)}")


def generate_national_overview(
    con: duckdb.DuckDBPyConnection,
    dist_dir: Path,
    country_parquet: Path,
    output_path: Path,
) -> Path:
    """Render the National Overview SVG (<100 KB) of GB 12NM extent, coastlines, and 100km tiles."""
    p100 = dist_dir / "bng_grid_100km.parquet"
    p10 = dist_dir / "bng_grid_10km.parquet"
    _require_inputs(p100, p10, country_parquet)

    extent_paths = [
        row[0]
        for row in con.execute(f"""
            SELECT ST_AsSVG(ST_Scale(geom, 0.001, 0.001), true, 0) AS d
            FROM (
                SELECT (unnest(ST_Dump(ST_Union_Agg(geometry)))).geom AS geom
                FROM read_parquet('{p10}')
            )
            WHERE d IS NOT NULL AND d <> ''
        """).fetchall()
    ]

    country_paths = con.execute(f"""
        SELECT
            lower(entity_name) AS country_cls,
            ST_AsSVG(
                ST_Scale(ST_SimplifyPreserveTopology(geom, 2000), 0.001, 0.001),
                true,
                0
            ) AS d
        FROM (
            SELECT entity_name, (unnest(ST_Dump(geometry))).geom AS geom
            FROM read_parquet('{country_parquet}')
        )
        WHERE ST_Area(geom) >= 4000000
    """).fetchall()

    tiles_100km = con.execute(f"""
        SELECT
            bng_ref,
            CAST(ROUND(ST_XMin(geometry) / 1000.0) AS INTEGER) AS x_km,
            CAST(ROUND(-ST_YMax(geometry) / 1000.0) AS INTEGER) AS y_svg
        FROM read_parquet('{p100}')
        ORDER BY bng_ref
    """).fetchall()

    parts: list[str] = [
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="-40 -1385 780 1445" width="780" height="1445" role="img" aria-labelledby="title desc">',
        '  <title id="title">OSGB Grids Plus — National Overview (EPSG:27700)</title>',
        '  <desc id="desc">Great Britain 12NM extent (10 km hectad footprint), onshore countries, and active 100 km British National Grid tiles.</desc>',
        "  <style>",
        "    svg { background: #f8fafc; font-family: system-ui, -apple-system, sans-serif; }",
        "    .title { font-size: 26px; font-weight: 700; fill: #0f172a; }",
        "    .subtitle { font-size: 14px; fill: #475569; }",
        "    .bng-frame { fill: #f1f5f9; stroke: #94a3b8; stroke-width: 1.2; stroke-dasharray: 6 4; }",
        "    .extent-12nm { fill: #dbeafe; fill-opacity: 0.75; stroke: #3b82f6; stroke-width: 1; }",
        "    .country-england { fill: #d1fae5; stroke: #059669; stroke-width: 0.9; }",
        "    .country-wales { fill: #fef3c7; stroke: #d97706; stroke-width: 0.9; }",
        "    .country-scotland { fill: #ede9fe; stroke: #7c3aed; stroke-width: 0.9; }",
        "    .grid-100km { fill: none; stroke: #334155; stroke-width: 0.8; stroke-opacity: 0.55; }",
        "    .label-100km { font-size: 18px; font-weight: 700; fill: #1e293b; text-anchor: middle; dominant-baseline: central; opacity: 0.78; }",
        "    .legend-text { font-size: 13px; fill: #334155; dominant-baseline: central; }",
        "    .attr { font-size: 11px; fill: #64748b; }",
        "  </style>",
        '  <text x="0" y="-1348" class="title">OSGB Grids Plus — Great Britain 12NM Overview</text>',
        '  <text x="0" y="-1324" class="subtitle">British National Grid (EPSG:27700) · 700 × 1,300 km extent · 60 active 100 km tiles · 4,130 hectads</text>',
        '  <rect x="0" y="-1300" width="700" height="1300" class="bng-frame" />',
        '  <g id="extent-12nm">',
    ]
    for d in extent_paths:
        parts.append(f'    <path class="extent-12nm" d="{html.escape(d)}" />')
    parts.append("  </g>")

    parts.append('  <g id="countries">')
    for country_cls, d in country_paths:
        if d:
            parts.append(
                f'    <path class="country-{html.escape(country_cls)}" d="{html.escape(d)}" />'
            )
    parts.append("  </g>")

    parts.append('  <g id="grid-100km">')
    for bng_ref, x_km, y_svg in tiles_100km:
        parts.append(
            f'    <rect x="{x_km}" y="{y_svg}" width="100" height="100" class="grid-100km" />'
        )
        parts.append(
            f'    <text x="{x_km + 50}" y="{y_svg + 50}" class="label-100km">{html.escape(bng_ref)}</text>'
        )
    parts.append("  </g>")

    # Legend & attribution footer
    parts.extend(
        [
            '  <g id="legend" transform="translate(0, 22)">',
            '    <rect x="0" y="-8" width="16" height="16" class="extent-12nm" />',
            '    <text x="22" y="0" class="legend-text">GB 12NM Extent</text>',
            '    <rect x="135" y="-8" width="16" height="16" class="country-england" />',
            '    <text x="157" y="0" class="legend-text">England</text>',
            '    <rect x="225" y="-8" width="16" height="16" class="country-wales" />',
            '    <text x="247" y="0" class="legend-text">Wales</text>',
            '    <rect x="302" y="-8" width="16" height="16" class="country-scotland" />',
            '    <text x="324" y="0" class="legend-text">Scotland</text>',
            '    <rect x="400" y="-8" width="16" height="16" class="grid-100km" />',
            '    <text x="422" y="0" class="legend-text">100 km Grid Tile</text>',
            '    <text x="0" y="24" class="attr">Contains OS, ONS &amp; devolved marine data © Crown copyright 2026 (OGL v3.0). Generated via DuckDB ST_AsSVG.</text>',
            "  </g>",
            "</svg>",
        ]
    )

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text("\n".join(parts) + "\n")
    return output_path


def generate_coastal_hectad_inset(
    con: duckdb.DuckDBPyConnection,
    dist_dir: Path,
    country_parquet: Path,
    output_path: Path,
    hectad: str = DEFAULT_HECTAD,
) -> Path:
    """Render a Coastal Hectad Inset SVG (<100 KB) showing 2km DINTY tetrads and 1km tiles."""
    p10 = dist_dir / "bng_grid_10km.parquet"
    p2 = dist_dir / "bng_grid_2km.parquet"
    p1 = dist_dir / "bng_grid_1km.parquet"
    _require_inputs(p10, p2, p1, country_parquet)

    bounds_row = con.execute(
        f"""
        SELECT
            ST_XMin(geometry), ST_YMin(geometry),
            ST_XMax(geometry), ST_YMax(geometry)
        FROM read_parquet('{p10}')
        WHERE bng_ref = ?
        """,
        [hectad],
    ).fetchone()
    if bounds_row is None:
        raise ValueError(f"Hectad {hectad!r} not found in {p10}")
    xmin, ymin, xmax, ymax = (float(v) for v in bounds_row)

    # 1 SVG unit = 10 metres (so the 10 km x 10 km hectad spans 0..1000 x -1000..0)
    scale = 0.1
    tiles_1km = con.execute(
        f"""
        WITH env AS (
            SELECT ST_MakeEnvelope(?, ?, ?, ?) AS box
        ),
        land AS (
            SELECT ST_Intersection(c.geometry, env.box) AS geom
            FROM read_parquet('{country_parquet}') c, env
            WHERE ST_Intersects(c.geometry, env.box)
        ),
        onshore_1km AS (
            SELECT DISTINCT t.bng_ref
            FROM read_parquet('{p1}') t
            JOIN land l ON ST_Intersects(t.geometry, l.geom)
            WHERE t.tile_10km = ?
            GROUP BY t.bng_ref
            HAVING SUM(ST_Area(ST_Intersection(t.geometry, l.geom))) >= 1.0
        )
        SELECT
            t.bng_ref,
            CAST(ROUND((ST_XMin(t.geometry) - ?) * {scale}) AS INTEGER) AS x_u,
            CAST(ROUND(-(ST_YMax(t.geometry) - ?) * {scale}) AS INTEGER) AS y_u,
            (o.bng_ref IS NOT NULL) AS is_onshore
        FROM read_parquet('{p1}') t
        LEFT JOIN onshore_1km o ON t.bng_ref = o.bng_ref
        WHERE t.tile_10km = ?
        ORDER BY t.bng_ref
        """,
        [xmin, ymin, xmax, ymax, hectad, xmin, ymin, hectad],
    ).fetchall()

    coast_paths = [
        row[0]
        for row in con.execute(
            f"""
            WITH env AS (
                SELECT ST_MakeEnvelope(?, ?, ?, ?) AS box
            ),
            clipped AS (
                SELECT (unnest(ST_Dump(ST_Intersection(c.geometry, env.box)))).geom AS geom
                FROM read_parquet('{country_parquet}') c, env
                WHERE ST_Intersects(c.geometry, env.box)
            )
            SELECT ST_AsSVG(
                ST_Scale(
                    ST_Translate(ST_SimplifyPreserveTopology(geom, 25), ?, ?),
                    {scale},
                    {scale}
                ),
                true,
                0
            ) AS d
            FROM clipped
            WHERE ST_Area(geom) >= 1.0
            """,
            [xmin, ymin, xmax, ymax, -xmin, -ymin],
        ).fetchall()
        if row[0]
    ]

    tetrads_2km = con.execute(
        f"""
        SELECT
            bng_ref,
            right(bng_ref, 1) AS tetrad_letter,
            CAST(ROUND((ST_XMin(geometry) - ?) * {scale}) AS INTEGER) AS x_u,
            CAST(ROUND(-(ST_YMax(geometry) - ?) * {scale}) AS INTEGER) AS y_u
        FROM read_parquet('{p2}')
        WHERE tile_10km = ?
        ORDER BY bng_ref
        """,
        [xmin, ymin, hectad],
    ).fetchall()

    e_km = int(round(xmin / 1000))
    n_km = int(round(ymin / 1000))

    parts: list[str] = [
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="-75 -1120 1135 1235" width="900" height="980" role="img" aria-labelledby="title desc">',
        f'  <title id="title">OSGB Grids Plus — Coastal Hectad Inset ({html.escape(hectad)})</title>',
        f'  <desc id="desc">10 km hectad {html.escape(hectad)} showing onshore coastline, 2 km DINTY tetrads, and 1 km onshore/offshore grid tiles.</desc>',
        "  <style>",
        "    svg { background: #f8fafc; font-family: system-ui, -apple-system, sans-serif; }",
        "    .title { font-size: 28px; font-weight: 700; fill: #0f172a; }",
        "    .subtitle { font-size: 16px; fill: #475569; }",
        "    .tile-offshore { fill: #dbeafe; stroke: #93c5fd; stroke-width: 1; }",
        "    .tile-onshore { fill: #ecfdf5; stroke: #6ee7b7; stroke-width: 1; }",
        "    .coastline { fill: #bbf7d0; fill-opacity: 0.65; stroke: #047857; stroke-width: 2.2; }",
        "    .tetrad-box { fill: none; stroke: #1e293b; stroke-width: 2.2; }",
        "    .tetrad-label { font-size: 38px; font-weight: 700; fill: #0f172a; fill-opacity: 0.42; text-anchor: middle; dominant-baseline: central; }",
        "    .hectad-border { fill: none; stroke: #0f172a; stroke-width: 3.5; }",
        "    .axis-label { font-size: 15px; fill: #475569; text-anchor: middle; }",
        "    .axis-label-y { font-size: 15px; fill: #475569; text-anchor: end; dominant-baseline: central; }",
        "    .legend-text { font-size: 15px; fill: #334155; dominant-baseline: central; }",
        "    .attr { font-size: 13px; fill: #64748b; }",
        "  </style>",
        f'  <text x="0" y="-1072" class="title">Coastal Hectad Inset — {html.escape(hectad)}</text>',
        '  <text x="0" y="-1040" class="subtitle">2 km DINTY Tetrads (A–Z omitting O) &amp; 1 km Grid Tiles · EPSG:27700</text>',
        '  <g id="tiles-1km">',
    ]
    for bng_ref, x_u, y_u, is_onshore in tiles_1km:
        cls = "tile-onshore" if is_onshore else "tile-offshore"
        parts.append(
            f'    <rect x="{x_u}" y="{y_u}" width="100" height="100" class="{cls}" data-ref="{html.escape(bng_ref)}" />'
        )
    parts.append("  </g>")

    parts.append('  <g id="coastline">')
    for d in coast_paths:
        parts.append(f'    <path class="coastline" d="{html.escape(d)}" />')
    parts.append("  </g>")

    parts.append('  <g id="tetrads-2km">')
    for _, letter, x_u, y_u in tetrads_2km:
        parts.append(
            f'    <rect x="{x_u}" y="{y_u}" width="200" height="200" class="tetrad-box" />'
        )
        parts.append(
            f'    <text x="{x_u + 100}" y="{y_u + 100}" class="tetrad-label">{html.escape(letter)}</text>'
        )
    parts.append("  </g>")

    parts.append('  <rect x="0" y="-1000" width="1000" height="1000" class="hectad-border" />')

    parts.append('  <g id="axes">')
    for step in range(0, 11, 2):
        x_u = step * 100
        y_u = -step * 100
        parts.append(f'    <text x="{x_u}" y="24" class="axis-label">{e_km + step} km E</text>')
        parts.append(f'    <text x="-12" y="{y_u}" class="axis-label-y">{n_km + step} km N</text>')
    parts.append("  </g>")

    parts.extend(
        [
            '  <g id="legend" transform="translate(0, 62)">',
            '    <rect x="0" y="-9" width="18" height="18" class="coastline" />',
            '    <text x="26" y="0" class="legend-text">Onshore Extent</text>',
            '    <rect x="175" y="-9" width="18" height="18" class="tile-onshore" />',
            '    <text x="201" y="0" class="legend-text">Onshore 1 km Tile</text>',
            '    <rect x="370" y="-9" width="18" height="18" class="tile-offshore" />',
            '    <text x="396" y="0" class="legend-text">Offshore 12NM 1 km Tile</text>',
            '    <rect x="615" y="-9" width="18" height="18" class="tetrad-box" />',
            '    <text x="641" y="0" class="legend-text">2 km DINTY Tetrad</text>',
            '    <text x="0" y="32" class="attr">Contains OS data © Crown copyright 2026 (OGL v3.0). Generated via DuckDB ST_AsSVG.</text>',
            "  </g>",
            "</svg>",
        ]
    )

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text("\n".join(parts) + "\n")
    return output_path


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    t0 = time.perf_counter()
    overview_path = args.output_dir / "gb_overview.svg"
    inset_path = args.output_dir / "coastal_hectad_inset.svg"

    with contextlib.closing(open_duckdb()) as con:
        generate_national_overview(con, args.dist_dir, args.country_parquet, overview_path)
        generate_coastal_hectad_inset(
            con, args.dist_dir, args.country_parquet, inset_path, hectad=args.hectad
        )

    for path in (overview_path, inset_path):
        size_bytes = path.stat().st_size
        if size_bytes >= MAX_SVG_BYTES:
            raise ValueError(
                f"{path} exceeded {MAX_SVG_BYTES:,} byte budget ({size_bytes:,} bytes)"
            )
        print(f"Wrote {path} ({size_bytes / 1024:.1f} KB)")
    print(f"Cartography complete in {time.perf_counter() - t0:.2f}s")


if __name__ == "__main__":
    main()
