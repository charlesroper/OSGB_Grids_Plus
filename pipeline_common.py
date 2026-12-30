"""Shared helpers, constants, and the canonical Release Asset catalogue for OSGB Grids Plus."""

from __future__ import annotations

import contextlib
import hashlib
import os
import secrets
from collections.abc import Generator
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

if TYPE_CHECKING:
    import duckdb

MirrorTarget = Literal["permissive", "vice_county", "github_only"]
MirrorVariant = Literal["permissive", "vice_county"]
AssetLocation = Literal["dist", "manifest", "snapshots"]


@dataclass(frozen=True, slots=True)
class SchemaField:
    """Column descriptor shared by Frictionless datapackage.json and verify_pipeline.py."""

    name: str
    type: str
    description: str


@dataclass(frozen=True, slots=True)
class GridResolutionSpec:
    """Canonical specification for one British National Grid (EPSG:27700) Grid Tile resolution."""

    label: str
    layer_name: str
    size_m: int
    sql_macro: str
    osbng_resolution: str | None
    naming_rule: str
    example_ref: str

    @property
    def area_m2(self) -> float:
        return float(self.size_m * self.size_m)

    @property
    def filename(self) -> str:
        return f"{self.layer_name}.parquet"


@dataclass(frozen=True, slots=True)
class ReleaseAssetSpec:
    """Canonical specification for one core Release Asset in a CalVer release."""

    key: str
    filename: str
    fmt: str
    mediatype: str
    licences: tuple[str, ...]
    mirror_target: MirrorTarget
    description: str
    gpkg_layer_identifier: str = ""
    site_summary: str | None = None
    schema: tuple[SchemaField, ...] | None = None
    primary_key: tuple[str, ...] = ()
    include_crs_in_schema: bool = False
    location: AssetLocation = "dist"
    hf_default: bool = False

    @property
    def licence_label(self) -> str:
        return " + ".join(self.licences)


RELEASE_TAG = "boundaries-cache"
STAGING_RELEASE_TAG = "boundaries-cache-staging"
DEFAULT_REPO = "charlesroper/OSGB_Grids_Plus"
DEFAULT_HF_REPO = "charlesroper/osgb-grids-plus"
DEFAULT_HF_VICE_COUNTY_REPO = "charlesroper/osgb-grids-plus-vice-county"
LATEST_RELEASE_TAG = "latest"
LATEST_DOWNLOAD_URL = f"https://github.com/{DEFAULT_REPO}/releases/latest/download/"
DATASET_CRS = "EPSG:27700"
DEFAULT_DATA_LICENCE = "CC-BY-4.0"
OGL_UK_LICENCE = "OGL-UK-3.0"
VICE_COUNTY_LICENCE = "GPL-3.0-only"
LICENCE_DEFS: dict[str, dict[str, str]] = {
    DEFAULT_DATA_LICENCE: {
        "name": DEFAULT_DATA_LICENCE,
        "title": "Creative Commons Attribution 4.0 International",
        "path": "https://creativecommons.org/licenses/by/4.0/",
    },
    OGL_UK_LICENCE: {
        "name": OGL_UK_LICENCE,
        "title": "Open Government Licence v3.0",
        "path": "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/",
    },
    VICE_COUNTY_LICENCE: {
        "name": VICE_COUNTY_LICENCE,
        "title": "GNU General Public License v3.0 only",
        "path": "https://www.gnu.org/licenses/gpl-3.0.html",
    },
}
BRIDGE_ASSET_NAME = "bng_admin_bridge.parquet"
VICE_COUNTY_BRIDGE_ASSET_NAME = "bng_admin_bridge_vice_county.parquet"
VICE_COUNTY_GPKG_ASSET_NAME = "osgb_vice_counties.gpkg"
GRID_GPKG_ASSET_NAME = "osgb_grids.gpkg"
ENTITIES_ASSET_NAME = "bng_entities.parquet"
MANIFEST_ASSET_NAME = "manifest.json"
ENRICHMENT_SNAPSHOTS_ASSET_NAME = "enrichment_snapshots.json"
VICE_COUNTY_DOMAIN = "vice_county"
OS_BDLINE_API = (
    "https://api.os.uk/downloads/v1/products/BoundaryLine/downloads?area=GB&format=GeoPackage"
)
ATTRIBUTION_PREFIX = f"OSGB Grids Plus by Charles Roper (https://github.com/{DEFAULT_REPO})."
UPSTREAM_PUBLISHERS: dict[str, str] = {
    "os": "Ordnance Survey",
    "mmo": "Marine Management Organisation (MMO)",
    "wnmp": "Welsh National Marine Plan",
    "marine_scotland": "Marine Scotland",
    "ons": "Office for National Statistics (ONS)",
    "natural_england": "Natural England",
    "nrw": "Natural Resources Wales (NRW)",
    "naturescot": "NatureScot",
}


def upstream_attribution(
    publishers: tuple[str, ...],
    *,
    built_at: datetime | str | None = None,
) -> str:
    """Format the upstream attribution statement for the given publishers."""
    year = parse_utc_timestamp(built_at).year
    names = (
        publishers[0]
        if len(publishers) == 1
        else f"{', '.join(publishers[:-1])}, and {publishers[-1]}"
    )
    return (
        f"{ATTRIBUTION_PREFIX} Contains {names} data "
        f"© Crown copyright and database right {year}, licensed under {OGL_UK_LICENCE}."
    )


@dataclass(frozen=True, slots=True)
class WorkspacePaths:
    """Canonical workspace file paths rooted at one directory."""

    base_dir: Path = Path(".")

    @property
    def enrichments_path(self) -> Path:
        return self.base_dir / "enrichments.toml"

    @property
    def snapshots_index_path(self) -> Path:
        return self.base_dir / ENRICHMENT_SNAPSHOTS_ASSET_NAME

    @property
    def boundary_cache(self) -> Path:
        return self.base_dir / "data/cache/gb_12nm_subdivided.parquet"

    @property
    def raw_meta_path(self) -> Path:
        return self.base_dir / "data/cache/boundary_sources.json"

    @property
    def country_boundaries_cache(self) -> Path:
        return self.base_dir / "data/cache/enrichments/country.parquet"

    @property
    def vice_county_boundaries_cache(self) -> Path:
        return self.base_dir / "data/cache/enrichments/vice_county.parquet"

    @property
    def dist_dir(self) -> Path:
        return self.base_dir / "dist"

    @property
    def bridge_cache_dir(self) -> Path:
        return self.base_dir / "data/cache/bridge"

    @property
    def bridge_parquet(self) -> Path:
        return self.dist_dir / BRIDGE_ASSET_NAME

    @property
    def vice_county_bridge_parquet(self) -> Path:
        return self.dist_dir / VICE_COUNTY_BRIDGE_ASSET_NAME

    @property
    def entities_parquet(self) -> Path:
        return self.dist_dir / ENTITIES_ASSET_NAME

    @property
    def gpkg_path(self) -> Path:
        return self.dist_dir / GRID_GPKG_ASSET_NAME

    @property
    def vice_county_gpkg_path(self) -> Path:
        return self.dist_dir / VICE_COUNTY_GPKG_ASSET_NAME

    @property
    def manifest_path(self) -> Path:
        return self.base_dir / MANIFEST_ASSET_NAME

    @property
    def datapackage_path(self) -> Path:
        return self.base_dir / "datapackage.json"

    @property
    def sha256sums_path(self) -> Path:
        return self.dist_dir / "SHA256SUMS"

    def resolve_path(self, path: Path) -> Path:
        return path if path.is_absolute() else self.base_dir / path


GRID_RESOLUTIONS: tuple[GridResolutionSpec, ...] = (
    GridResolutionSpec(
        "100km", "bng_grid_100km", 100_000, "bng_100km", "100km", "Two-letter 100km prefix", "TQ"
    ),
    GridResolutionSpec(
        "50km",
        "bng_grid_50km",
        50_000,
        "bng_50km",
        "50km",
        "Quadrant (NW/NE/SW/SE on 100km)",
        "TQSW",
    ),
    GridResolutionSpec(
        "20km", "bng_grid_20km", 20_000, "bng_20km", None, "SW-corner even-digit Hectad", "TQ28"
    ),
    GridResolutionSpec(
        "10km",
        "bng_grid_10km",
        10_000,
        "bng_10km",
        "10km",
        "Hectad (100km prefix + 2 digits)",
        "TQ38",
    ),
    GridResolutionSpec(
        "5km",
        "bng_grid_5km",
        5_000,
        "bng_5km",
        "5km",
        "Quadrant (NW/NE/SW/SE on Hectad)",
        "TQ38SW",
    ),
    GridResolutionSpec(
        "2km", "bng_grid_2km", 2_000, "bng_2km", None, "DINTY Tetrad (A–Z omitting O)", "TQ38A"
    ),
    GridResolutionSpec(
        "1km",
        "bng_grid_1km",
        1_000,
        "bng_1km",
        "1km",
        "Monad (100km prefix + 4 digits)",
        "TQ3080",
    ),
)
GRID_LAYER_ORDER: tuple[str, ...] = tuple(spec.layer_name for spec in GRID_RESOLUTIONS)

BRIDGE_INDEX_COLUMNS: tuple[str, ...] = ("domain", "resolution", "bng_ref", "entity_code")
VICE_COUNTY_BRIDGE_INDEX_COLUMNS: tuple[str, ...] = ("bng_ref", "resolution", "entity_code")

GRID_SCHEMA: tuple[SchemaField, ...] = (
    SchemaField("bng_ref", "string", "Canonical unspaced British National Grid reference."),
    SchemaField("tile_100km", "string", "Parent 100km Grid Tile prefix."),
    SchemaField("tile_10km", "string", "Parent 10km hectad (null coarser than 10km)."),
    SchemaField("england", "boolean", "Overlaps England 12NM extent by >= 1.0 m^2."),
    SchemaField("wales", "boolean", "Overlaps Wales 12NM extent by >= 1.0 m^2."),
    SchemaField("scotland", "boolean", "Overlaps Scotland 12NM extent by >= 1.0 m^2."),
    SchemaField(
        "geometry", "any", "Grid Tile geometry in EPSG:27700 (OSGB36 / British National Grid)."
    ),
)
BRIDGE_SCHEMA: tuple[SchemaField, ...] = (
    SchemaField("bng_ref", "string", "Grid reference matching a Grid Tile at resolution."),
    SchemaField("resolution", "string", "Lowercase tile resolution ('100km'..'1km')."),
    SchemaField("domain", "string", "Boundary Domain key."),
    SchemaField("entity_code", "string", "Official identifier for the Entity."),
    SchemaField("entity_name", "string", "Official name of the Entity."),
    SchemaField("intersection_area_m2", "number", "Overlap area in square metres (>= 1.0)."),
    SchemaField("coverage_pct", "number", "Overlap area as percentage of tile area."),
)
ENTITIES_SCHEMA: tuple[SchemaField, ...] = (
    SchemaField("domain", "string", "Boundary Domain key."),
    SchemaField("entity_code", "string", "Official identifier for the Entity."),
    SchemaField("entity_name", "string", "Official name of the Entity."),
    SchemaField("licence", "string", "SPDX licence identifier for this Entity's source data."),
    SchemaField(
        "target_bridge_file", "string", "Bridge Parquet asset containing rows for this Entity."
    ),
)

# Strictly the 14 core Release Assets; generated descriptors (datapackage.json, SHA256SUMS) sit outside.
RELEASE_ASSETS: tuple[ReleaseAssetSpec, ...] = (
    *(
        ReleaseAssetSpec(
            key=spec.layer_name,
            filename=spec.filename,
            fmt="parquet",
            mediatype="application/vnd.apache.parquet",
            licences=(DEFAULT_DATA_LICENCE, "OGL-UK-3.0"),
            mirror_target="permissive",
            description=(
                f"British National Grid ({{crs}}, OSGB36) {spec.label} Grid Tiles "
                "across the Great Britain 12NM extent."
            ),
            gpkg_layer_identifier=f"British National Grid ({{crs}}, OSGB36) {spec.label} Grid Tiles",
            schema=GRID_SCHEMA,
            primary_key=("bng_ref",),
            include_crs_in_schema=True,
        )
        for spec in GRID_RESOLUTIONS
    ),
    ReleaseAssetSpec(
        key="bng_admin_bridge",
        filename=BRIDGE_ASSET_NAME,
        fmt="parquet",
        mediatype="application/vnd.apache.parquet",
        licences=(DEFAULT_DATA_LICENCE, "OGL-UK-3.0"),
        mirror_target="permissive",
        description=(
            "Administrative Bridge linking Grid Tiles to six OGL-UK-3.0 Domains "
            "(excludes vice_county)."
        ),
        gpkg_layer_identifier="British National Grid ({crs}, OSGB36) Administrative Bridge",
        site_summary="Boundary lookup table (six OGL-UK-3.0 boundary sets)",
        schema=BRIDGE_SCHEMA,
        hf_default=True,
    ),
    ReleaseAssetSpec(
        key="bng_admin_bridge_vice_county",
        filename=VICE_COUNTY_BRIDGE_ASSET_NAME,
        fmt="parquet",
        mediatype="application/vnd.apache.parquet",
        licences=(VICE_COUNTY_LICENCE,),
        mirror_target="vice_county",
        description=(
            "Standalone Administrative Bridge for GPL-3.0-only Watsonian vice-counties "
            "(omitted from osgb_grids.gpkg)."
        ),
        site_summary="Boundary lookup table: Watsonian vice-counties",
        schema=BRIDGE_SCHEMA,
        hf_default=True,
    ),
    ReleaseAssetSpec(
        key="bng_entities",
        filename=ENTITIES_ASSET_NAME,
        fmt="parquet",
        mediatype="application/vnd.apache.parquet",
        licences=(DEFAULT_DATA_LICENCE,),
        mirror_target="permissive",
        description=(
            "Distinct Entity lookup across all seven Domains with SPDX licence "
            "and target_bridge_file hints."
        ),
        site_summary="List of all boundary areas across all seven sets, with licence notes",
        schema=ENTITIES_SCHEMA,
    ),
    ReleaseAssetSpec(
        key="osgb_grids_gpkg",
        filename=GRID_GPKG_ASSET_NAME,
        fmt="gpkg",
        mediatype="application/geopackage+sqlite3",
        licences=(DEFAULT_DATA_LICENCE, "OGL-UK-3.0"),
        mirror_target="github_only",
        description=(
            "All-in-one GeoPackage ({crs}) with seven Grid Tile layers and "
            "the indexed permissive bng_admin_bridge table (zero vice_county rows)."
        ),
        site_summary="All-in-one GeoPackage (seven grid layers plus the main lookup table)",
    ),
    ReleaseAssetSpec(
        key="osgb_vice_counties_gpkg",
        filename=VICE_COUNTY_GPKG_ASSET_NAME,
        fmt="gpkg",
        mediatype="application/geopackage+sqlite3",
        licences=(VICE_COUNTY_LICENCE,),
        mirror_target="github_only",
        description=(
            "Standalone GPL-3.0-only GeoPackage ({crs}) with 111 Watsonian "
            "vice-county polygons and the indexed bng_admin_bridge_vice_county attributes "
            "table (GitHub Releases only)."
        ),
        site_summary=(
            "Standalone GeoPackage (111 Watsonian vice-county boundaries plus lookup table)"
        ),
    ),
    ReleaseAssetSpec(
        key="manifest",
        filename=MANIFEST_ASSET_NAME,
        fmt="json",
        mediatype="application/json",
        licences=(DEFAULT_DATA_LICENCE,),
        mirror_target="github_only",
        description="Build manifest with provenance, versions, CRS, licences, and SHA-256 digests.",
        location="manifest",
    ),
    ReleaseAssetSpec(
        key="enrichment_snapshots",
        filename=ENRICHMENT_SNAPSHOTS_ASSET_NAME,
        fmt="json",
        mediatype="application/json",
        licences=(DEFAULT_DATA_LICENCE,),
        mirror_target="github_only",
        description="Boundary Snapshot index with authoritative source URLs, licences, and SHA-256 digests.",
        location="snapshots",
    ),
)
RELEASE_ASSETS_BY_NAME: dict[str, ReleaseAssetSpec] = {a.filename: a for a in RELEASE_ASSETS}
RELEASE_ASSETS_BY_KEY: dict[str, ReleaseAssetSpec] = {a.key: a for a in RELEASE_ASSETS}
GENERATED_DESCRIPTOR_LICENCES: dict[str, str] = {
    "datapackage.json": DEFAULT_DATA_LICENCE,
    "SHA256SUMS": DEFAULT_DATA_LICENCE,
}


def schema_field_names(fields: tuple[SchemaField, ...]) -> list[str]:
    """Return ordered column names from a schema specification."""
    return [f.name for f in fields]


def schema_fields_metadata(fields: tuple[SchemaField, ...]) -> list[dict[str, str]]:
    """Return Frictionless Data Package v2 field dicts from a schema specification."""
    return [{"name": f.name, "type": f.type, "description": f.description} for f in fields]


def hf_mirror_parquets(variant: MirrorVariant) -> tuple[str, ...]:
    """Return Parquet Release Asset filenames routed to the given Hugging Face mirror variant."""
    return tuple(
        a.filename
        for a in sorted(RELEASE_ASSETS, key=lambda spec: not spec.hf_default)
        if a.fmt == "parquet" and a.mirror_target == variant
    )


def hf_mirror_licences(variant: MirrorVariant) -> tuple[str, ...]:
    """Return deduplicated licence text filenames required for a Hugging Face mirror variant."""
    seen: dict[str, None] = {}
    for asset in RELEASE_ASSETS:
        if asset.fmt == "parquet" and asset.mirror_target == variant:
            for spdx in asset.licences:
                seen[f"{spdx}.txt"] = None
    return tuple(seen)


def asset_licence_label(filename: str) -> str:
    """Return the human-readable SPDX licence label for a Release Asset or generated descriptor."""
    spec = RELEASE_ASSETS_BY_NAME.get(filename)
    if spec is not None:
        return spec.licence_label
    if filename in GENERATED_DESCRIPTOR_LICENCES:
        return GENERATED_DESCRIPTOR_LICENCES[filename]
    raise KeyError(f"Unknown release asset filename: {filename!r}")


def release_asset_path(
    spec: ReleaseAssetSpec, dist_dir: Path, manifest_path: Path, snapshots_path: Path
) -> Path:
    """Resolve the on-disk path for a core Release Asset."""
    if spec.location == "manifest":
        return manifest_path
    if spec.location == "snapshots":
        return snapshots_path
    return dist_dir / spec.filename


def core_release_assets(dist_dir: Path, manifest_path: Path, snapshots_path: Path) -> list[Path]:
    """Return the canonical list of 14 core Release Asset paths (excluding datapackage/SHA256SUMS)."""
    return [
        release_asset_path(spec, dist_dir, manifest_path, snapshots_path) for spec in RELEASE_ASSETS
    ]


@contextlib.contextmanager
def atomic_output_path(path: Path) -> Generator[Path]:
    """Yield a sibling temporary path and atomically replace `path` on clean exit."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f".{path.name}.{os.getpid()}.{secrets.token_hex(6)}.tmp{path.suffix}")
    try:
        yield tmp_path
        tmp_path.replace(path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def atomic_write_text(path: Path, text: str) -> None:
    """Write UTF-8 text atomically via a sibling temporary file."""
    with atomic_output_path(path) as tmp_path:
        tmp_path.write_text(text)


def copy_parquet_atomic(
    con: duckdb.DuckDBPyConnection,
    select_sql: str,
    output_path: Path,
    *,
    extra_options: str = "",
) -> None:
    """Write a ZSTD Parquet output atomically via a sibling temporary file."""
    options = f", {extra_options}" if extra_options else ""
    with atomic_output_path(output_path) as tmp_path:
        con.execute(
            f"COPY ({select_sql}) TO '{tmp_path}' (FORMAT PARQUET, COMPRESSION ZSTD{options})"
        )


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


def parse_utc_timestamp(value: datetime | str | None = None) -> datetime:
    """Resolve an explicit UTC build timestamp, or the current UTC time when omitted."""
    if value is None:
        return datetime.now(timezone.utc)
    ts = value if isinstance(value, datetime) else datetime.fromisoformat(value)
    if ts.tzinfo is None:
        raise ValueError("Build timestamp must include a UTC offset")
    return ts.astimezone(timezone.utc)


def format_utc_timestamp(value: datetime | str | None = None) -> str:
    """Preserve an accepted UTC timestamp spelling, or format the current UTC time."""
    if value is None:
        return datetime.now(timezone.utc).isoformat()
    parse_utc_timestamp(value)
    return value if isinstance(value, str) else value.isoformat()


def dataset_version(timestamp: datetime | str | None = None) -> str:
    """Return the UTC CalVer series (YYYY.0M); release.yml computes the MICRO tag post-build."""
    ts = parse_utc_timestamp(timestamp)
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
    return {"OGL v3.0": OGL_UK_LICENCE, "GPL-3.0": VICE_COUNTY_LICENCE}.get(licence, licence)


def target_bridge_file(domain: str) -> str:
    return VICE_COUNTY_BRIDGE_ASSET_NAME if domain == VICE_COUNTY_DOMAIN else BRIDGE_ASSET_NAME


def fmt_int(value: Any) -> str:
    if isinstance(value, bool) or value is None:
        return "—"
    if isinstance(value, int):
        return f"{value:,}"
    return str(value)


def fmt_code_list(items: list[str], conjunction: str = "and") -> str:
    """Format names as backticked inline code joined with a prose conjunction."""
    quoted = [f"`{item}`" for item in items]
    if len(quoted) <= 1:
        return "".join(quoted)
    return f"{', '.join(quoted[:-1])} {conjunction} {quoted[-1]}"


def fmt_bytes(size_bytes: int) -> str:
    if size_bytes >= 1024 * 1024:
        return f"{size_bytes / (1024 * 1024):.1f} MiB"
    if size_bytes >= 1024:
        return f"{size_bytes / 1024:.1f} KiB"
    return f"{size_bytes} B"


def _hash_file(path: Path, algorithm: str) -> str:
    h = hashlib.new(algorithm)
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def md5_file(path: Path) -> str:
    return _hash_file(path, "md5")


def sha256_file(path: Path) -> str:
    return _hash_file(path, "sha256")
