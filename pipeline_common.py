"""Shared helpers and repository constants for OSGB Grids Plus pipeline scripts."""

from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import duckdb

RELEASE_TAG = "boundaries-cache"
DEFAULT_REPO = "charlesroper/OSGB_Grids_Plus"
LATEST_RELEASE_TAG = "latest"
LATEST_DOWNLOAD_URL = f"https://github.com/{DEFAULT_REPO}/releases/latest/download/"
DATASET_CRS = "EPSG:27700"
DEFAULT_DATA_LICENCE = "CC-BY-4.0"
VICE_COUNTY_LICENCE = "GPL-3.0-only"
OS_BDLINE_API = (
    "https://api.os.uk/downloads/v1/products/BoundaryLine/downloads?area=GB&format=GeoPackage"
)
ATTRIBUTION_PREFIX = f"OSGB Grids Plus by Charles Roper (https://github.com/{DEFAULT_REPO})."


def dataset_version() -> str:
    """Return the UTC CalVer series (YYYY.0M); release.yml computes the MICRO tag post-build."""
    ts = datetime.now(timezone.utc)
    return f"{ts.year}.{ts.month:02d}"


def parquet_kv_metadata_sql(
    *, title: str, licence: str, attribution: str, version: str | None = None
) -> str:
    """Format a DuckDB COPY ... KV_METADATA clause with SQL-escaped string entries."""
    entries = {
        "title": title,
        "licence": licence,
        "attribution": attribution,
        "version": version if version is not None else dataset_version(),
    }
    pairs = ", ".join(
        "'" + k.replace("'", "''") + "': '" + v.replace("'", "''") + "'" for k, v in entries.items()
    )
    return f"KV_METADATA {{{pairs}}}"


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
