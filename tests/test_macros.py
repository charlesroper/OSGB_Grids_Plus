"""Fast unit tests for BNG DuckDB SQL macros and mechanical repository guardrails."""

from __future__ import annotations

from pathlib import Path

import osbng
import pytest

import build_grids

REPO_ROOT = Path(__file__).resolve().parent.parent
CLI_SCRIPTS = sorted(REPO_ROOT.glob("*.py"))


@pytest.fixture(scope="module")
def con():
    conn = build_grids.open_duckdb()
    yield conn
    conn.close()


@pytest.mark.parametrize(
    ("x", "y"),
    [
        (0, 0),
        (530_000, 180_000),
        (534_567, 187_654),
        (325_432, 673_210),
        (400_123, 1_205_678),
        (655_999, 1_220_300),
    ],
)
@pytest.mark.parametrize(
    ("macro", "osbng_res"),
    [
        ("bng_100km", "100km"),
        ("bng_50km", "50km"),
        ("bng_10km", "10km"),
        ("bng_5km", "5km"),
        ("bng_1km", "1km"),
    ],
)
def test_bng_macros_match_osbng_on_arbitrary_coords(
    con, x: int, y: int, macro: str, osbng_res: str
):
    got = con.execute(f"SELECT {macro}(?, ?)", [x, y]).fetchone()[0]
    expected = osbng.xy_to_bng(x, y, osbng_res).bng_ref_compact
    assert got == expected


@pytest.mark.parametrize(
    ("x", "y", "expected"),
    [
        (520_000, 180_000, "TQ28"),
        (530_000, 190_000, "TQ28"),
        (539_999, 199_999, "TQ28"),
        (540_000, 200_000, "TL40"),
        (0, 0, "SV00"),
        (19_999, 19_999, "SV00"),
    ],
)
def test_bng_20km_snaps_arbitrary_coords_to_even_sw_corner(con, x: int, y: int, expected: str):
    got = con.execute("SELECT bng_20km(?, ?)", [x, y]).fetchone()[0]
    assert got == expected


def test_bng_2km_dinty_full_25_cell_layout(con):
    alphabet = "ABCDEFGHIJKLMNPQRSTUVWXYZ"
    assert len(alphabet) == 25
    assert "O" not in alphabet

    for col in range(5):
        for row in range(5):
            # Pick an interior point inside each 2km tetrad of TQ38
            x = 530_000 + col * 2_000 + 750
            y = 180_000 + row * 2_000 + 1_250
            expected = f"TQ38{alphabet[col * 5 + row]}"
            got = con.execute("SELECT bng_2km(?, ?)", [x, y]).fetchone()[0]
            assert got == expected

    # Row 4 (y + 6000m) spells D-I-N-T-Y West to East
    dinty_row = [
        con.execute("SELECT right(bng_2km(?, ?), 1)", [530_000 + c * 2_000, 186_000]).fetchone()[0]
        for c in range(5)
    ]
    assert "".join(dinty_row) == "DINTY"


def test_mechanical_guardrails_no_gdal_and_required_pragmas():
    assert CLI_SCRIPTS, "Expected standalone CLI scripts at repo root"
    for script in CLI_SCRIPTS:
        text = script.read_text()
        assert "ST_Read" not in text, f"{script.name}: GDAL ST_Read is banned"
        assert "FORMAT GDAL" not in text, f"{script.name}: GDAL FORMAT GDAL is banned"
        assert "# /// script" in text, f"{script.name}: missing PEP 723 inline metadata"
        if "duckdb.connect(" in text:
            assert "geometry_always_xy = true" in text, (
                f"{script.name}: missing mandatory pragma geometry_always_xy = true"
            )
            assert "geometry_minimum_shredding_size = 0" in text, (
                f"{script.name}: missing mandatory pragma geometry_minimum_shredding_size = 0"
            )
        for lineno, line in enumerate(text.splitlines(), start=1):
            if "# noqa" in line:
                assert "shortcut:" in line, (
                    f"{script.name}:{lineno}: '# noqa' suppression must include a 'shortcut:' explanation"
                )
