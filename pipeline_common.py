"""Shared helpers and repository constants for OSGB Grids Plus pipeline scripts."""

from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import duckdb

RELEASE_TAG = "boundaries-cache"
DEFAULT_REPO = "charlesroper/OSGB_Grids_Plus"
DEFAULT_HF_REPO = "charlesroper/osgb-grids-plus"
DEFAULT_HF_VICE_COUNTY_REPO = "charlesroper/osgb-grids-plus-vice-county"
LATEST_RELEASE_TAG = "latest"
LATEST_DOWNLOAD_URL = f"https://github.com/{DEFAULT_REPO}/releases/latest/download/"
DATASET_CRS = "EPSG:27700"
DEFAULT_DATA_LICENCE = "CC-BY-4.0"
VICE_COUNTY_LICENCE = "GPL-3.0-only"
LICENCE_DEFS: dict[str, dict[str, str]] = {
    "CC-BY-4.0": {
        "name": "CC-BY-4.0",
        "title": "Creative Commons Attribution 4.0 International",
        "path": "https://creativecommons.org/licenses/by/4.0/",
    },
    "OGL-UK-3.0": {
        "name": "OGL-UK-3.0",
        "title": "Open Government Licence v3.0",
        "path": "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/",
    },
    "GPL-3.0-only": {
        "name": "GPL-3.0-only",
        "title": "GNU General Public License v3.0 only",
        "path": "https://www.gnu.org/licenses/gpl-3.0.html",
    },
}
BRIDGE_ASSET_NAME = "bng_admin_bridge.parquet"
VICE_COUNTY_BRIDGE_ASSET_NAME = "bng_admin_bridge_vice_county.parquet"
VICE_COUNTY_GPKG_ASSET_NAME = "osgb_vice_counties.gpkg"
VICE_COUNTY_DOMAIN = "vice_county"
OS_BDLINE_API = (
    "https://api.os.uk/downloads/v1/products/BoundaryLine/downloads?area=GB&format=GeoPackage"
)
GRID_LAYER_ORDER = (
    "bng_grid_100km",
    "bng_grid_50km",
    "bng_grid_20km",
    "bng_grid_10km",
    "bng_grid_5km",
    "bng_grid_2km",
    "bng_grid_1km",
)
ATTRIBUTION_PREFIX = f"OSGB Grids Plus by Charles Roper (https://github.com/{DEFAULT_REPO})."


def core_release_assets(dist_dir: Path, manifest_path: Path, snapshots_path: Path) -> list[Path]:
    """Return the canonical list of 14 core release asset paths (excluding datapackage/SHA256SUMS)."""
    return [
        *(dist_dir / f"{layer}.parquet" for layer in GRID_LAYER_ORDER),
        dist_dir / "bng_admin_bridge.parquet",
        dist_dir / "bng_admin_bridge_vice_county.parquet",
        dist_dir / "bng_entities.parquet",
        dist_dir / "osgb_grids.gpkg",
        dist_dir / VICE_COUNTY_GPKG_ASSET_NAME,
        manifest_path,
        snapshots_path,
    ]


def atomic_write_text(path: Path, text: str) -> None:
    """Write UTF-8 text atomically via a sibling temporary file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f".{path.name}.tmp")
    tmp_path.write_text(text)
    tmp_path.replace(path)


def collect_upstream_sources(
    manifest: dict[str, Any], snapshots: dict[str, Any]
) -> list[dict[str, str]]:
    """Derive deduplicated authoritative source entries from manifest and snapshot metadata."""
    sources: list[dict[str, str]] = []
    seen_urls: set[str] = set()

    def _add(title: str, url: str | None) -> None:
        if not url or not url.startswith(("https://", "http://")) or url in seen_urls:
            return
        seen_urls.add(url)
        sources.append({"title": title, "path": url})

    upstream = manifest.get("upstream_sources", {})
    os_bl = upstream.get("os_boundary_line", {})
    _add("Ordnance Survey Boundary-Line", os_bl.get("api_url"))
    for country_meta in upstream.get("marine_12nm", {}).values():
        if isinstance(country_meta, dict):
            _add(
                str(country_meta.get("name", "UK 12NM Marine Boundary")),
                country_meta.get("query_url"),
            )

    for domain_name, domain_meta in snapshots.get("domains", {}).items():
        if not isinstance(domain_meta, dict):
            continue
        title = str(domain_meta.get("name", domain_name))
        for src in domain_meta.get("sources", []):
            if isinstance(src, dict):
                _add(title, src.get("source"))

    return sources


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


def spdx_licence(licence: str) -> str:
    # shortcut: passes unmapped strings through; raise ValueError if enrichments.toml adds new licences
    return {"OGL v3.0": "OGL-UK-3.0", "GPL-3.0": VICE_COUNTY_LICENCE}.get(licence, licence)


def target_bridge_file(domain: str) -> str:
    return VICE_COUNTY_BRIDGE_ASSET_NAME if domain == VICE_COUNTY_DOMAIN else BRIDGE_ASSET_NAME


def fmt_int(value: Any) -> str:
    if isinstance(value, bool) or value is None:
        return "—"
    if isinstance(value, int):
        return f"{value:,}"
    return str(value)


def fmt_bytes(size_bytes: int) -> str:
    if size_bytes >= 1024 * 1024:
        return f"{size_bytes / (1024 * 1024):.1f} MiB"
    if size_bytes >= 1024:
        return f"{size_bytes / 1024:.1f} KiB"
    return f"{size_bytes} B"


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()
