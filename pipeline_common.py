"""Shared helpers and repository constants for OSGB Grids Plus pipeline scripts."""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import duckdb

RELEASE_TAG = "boundaries-cache"
DEFAULT_REPO = "charlesroper/OSGB_Grids_Plus"


def open_duckdb() -> duckdb.DuckDBPyConnection:
    """Open DuckDB with the spatial extension and mandatory geometry pragmas."""
    import duckdb

    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial;")
    con.execute("SET geometry_always_xy = true;")
    con.execute("SET geometry_minimum_shredding_size = 0;")
    return con


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()
