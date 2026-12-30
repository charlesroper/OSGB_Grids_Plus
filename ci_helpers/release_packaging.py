"""Release metadata packaging and CalVer release orchestration."""

from __future__ import annotations

import hashlib
import json
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from boundary_snapshots import BoundarySnapshotStore
from ci_helpers.ci_reporting import (
    has_meaningful_data_diff,
    render_data_diff_markdown,
    term_key_markdown,
)
from github_adapter import GitHubAdapter, GitHubCLIAdapter
from pipeline_common import (
    DATASET_CRS,
    DEFAULT_DATA_LICENCE,
    DEFAULT_REPO,
    ENRICHMENT_SNAPSHOTS_ASSET_NAME,
    GRID_LAYER_ORDER,
    GRID_RESOLUTIONS,
    LICENCE_DEFS,
    MANIFEST_ASSET_NAME,
    RELEASE_ASSETS,
    RELEASE_TAG,
    STAGING_RELEASE_TAG,
    VICE_COUNTY_LICENCE,
    WorkspacePaths,
    asset_licence_label,
    atomic_write_text,
    collect_upstream_sources,
    core_release_assets,
    dataset_version,
    fmt_code_list,
    release_asset_path,
    schema_fields_metadata,
    sha256_file,
)
from pipeline_common import fmt_bytes as _fmt_bytes
from pipeline_common import fmt_int as _fmt_int


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def compute_next_calver(existing_tags: list[str], now: datetime | None = None) -> str:
    """Return the next bare CalVer YYYY.0M.MICRO tag for the current UTC month."""
    dt = (_utc_now() if now is None else now).astimezone(timezone.utc)
    prefix = f"{dt.year:04d}.{dt.month:02d}."
    pattern = re.compile(rf"^{re.escape(prefix)}(\d+)$")
    micros = [int(m.group(1)) for tag in existing_tags if (m := pattern.match(tag))]
    next_micro = max(micros) + 1 if micros else 0
    return f"{prefix}{next_micro}"


def _asset_row_key(filename: str) -> str | None:
    if filename.endswith(".parquet"):
        return filename.removesuffix(".parquet")
    return None


def _upstream_licences() -> list[str]:
    return list(
        dict.fromkeys(
            licence
            for asset in RELEASE_ASSETS
            for licence in asset.licences
            if licence not in (DEFAULT_DATA_LICENCE, VICE_COUNTY_LICENCE)
        )
    )


def _render_datapackage(package: dict[str, Any]) -> str:
    return json.dumps(package, indent=2) + "\n"


def _release_download_base_url(*, repo: str, tag: str) -> str:
    return f"https://github.com/{repo}/releases/download/{tag}"


def _build_datapackage(
    *,
    dist_dir: Path = Path("dist"),
    manifest_path: Path = Path(MANIFEST_ASSET_NAME),
    snapshots_path: Path = Path(ENRICHMENT_SNAPSHOTS_ASSET_NAME),
    repo: str = DEFAULT_REPO,
    version: str | None = None,
    base_url: str | None = None,
) -> dict[str, Any]:
    """Build a Frictionless Data Package v2 descriptor from built outputs and manifests."""
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
    snapshots = json.loads(snapshots_path.read_text()) if snapshots_path.exists() else {}
    manifest_dl = str(manifest.get("download_url") or "")
    resolved_base = (
        base_url.rstrip("/")
        if base_url is not None
        else manifest_dl.rstrip("/")
        if manifest_dl
        else f"https://github.com/{repo}/releases/latest/download"
    )
    resolved_crs = str(manifest.get("crs") or DATASET_CRS)
    resolved_licence = str(manifest.get("licence") or DEFAULT_DATA_LICENCE)
    resolved_version = version if version is not None else dataset_version(manifest.get("built_at"))
    resolution_range = f"{GRID_RESOLUTIONS[0].label} to {GRID_RESOLUTIONS[-1].label}"
    permissive_licences = " / ".join([resolved_licence, *_upstream_licences()])
    vice_county_assets = " and ".join(
        asset.filename for asset in RELEASE_ASSETS if VICE_COUNTY_LICENCE in asset.licences
    )
    description = (
        f"Ready-to-use British National Grid ({resolved_crs}, OSGB36) Grid Tiles "
        f"({resolution_range}) and pre-computed Administrative Bridge datasets across the "
        "Great Britain 12NM extent. "
        f"Default outputs are permissive ({permissive_licences}); {VICE_COUNTY_LICENCE} "
        f"vice_county data ships separately in {vice_county_assets}."
    )

    resources: list[dict[str, Any]] = []
    for spec in RELEASE_ASSETS:
        path = release_asset_path(spec, dist_dir, manifest_path, snapshots_path)
        if not path.exists():
            raise FileNotFoundError(f"Missing asset for datapackage.json: {path}")
        licence_ids = [
            resolved_licence if lid == DEFAULT_DATA_LICENCE else lid for lid in spec.licences
        ]
        entry: dict[str, Any] = {
            "name": spec.key,
            "path": f"{resolved_base}/{path.name}",
            "format": spec.fmt,
            "mediatype": spec.mediatype,
            "bytes": path.stat().st_size,
            "hash": f"sha256:{sha256_file(path)}",
            "description": spec.description.format(crs=resolved_crs),
            "licenses": [LICENCE_DEFS[lid] for lid in licence_ids],
        }
        if spec.schema is not None:
            schema: dict[str, Any] = {}
            if spec.primary_key:
                schema["primaryKey"] = list(spec.primary_key)
            schema["fields"] = schema_fields_metadata(spec.schema)
            if spec.include_crs_in_schema:
                schema["crs"] = resolved_crs
            entry["schema"] = schema
        resources.append(entry)

    package: dict[str, Any] = {
        "$schema": "https://datapackage.org/profiles/2.0/datapackage.json",
        "name": "osgb-grids-plus",
        "title": f"OSGB Grids Plus — British National Grid ({resolved_crs}, OSGB36)",
        "description": description,
        "version": resolved_version,
        "homepage": f"https://github.com/{repo}",
        "licenses": [LICENCE_DEFS[resolved_licence]],
        "contributors": [{"title": "Charles Roper", "roles": ["author", "maintainer"]}],
        "keywords": [
            "british-national-grid",
            "bng",
            "osgb",
            "osgb36",
            "epsg-27700",
            "geoparquet",
            "geopackage",
            "great-britain",
        ],
        "sources": collect_upstream_sources(manifest, snapshots),
        "resources": resources,
    }
    return package


def generate_datapackage(
    *,
    dist_dir: Path = Path("dist"),
    manifest_path: Path = Path(MANIFEST_ASSET_NAME),
    snapshots_path: Path = Path(ENRICHMENT_SNAPSHOTS_ASSET_NAME),
    out_path: Path = Path("datapackage.json"),
    repo: str = DEFAULT_REPO,
    version: str | None = None,
    base_url: str | None = None,
) -> dict[str, Any]:
    """Generate a Frictionless Data Package v2 descriptor from built outputs and manifests."""
    package = _build_datapackage(
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        repo=repo,
        version=version,
        base_url=base_url,
    )
    atomic_write_text(out_path, _render_datapackage(package))
    return package


def _sha256sums_text(digests: dict[str, str]) -> str:
    return "\n".join(f"{digests[name]}  {name}" for name in sorted(digests)) + "\n"


def generate_sha256sums(paths: list[Path], out_path: Path) -> str:
    """Write a coreutils sha256sum-compatible checksum file covering paths (sorted by name)."""
    text = _sha256sums_text({path.name: sha256_file(path) for path in paths})
    atomic_write_text(out_path, text)
    return text


def generate_metadata(
    *,
    dist_dir: Path = Path("dist"),
    manifest_path: Path = Path(MANIFEST_ASSET_NAME),
    snapshots_path: Path = Path(ENRICHMENT_SNAPSHOTS_ASSET_NAME),
    datapackage_path: Path = Path("datapackage.json"),
    sha256sums_path: Path | None = None,
    repo: str = DEFAULT_REPO,
    version: str | None = None,
    base_url: str | None = None,
) -> tuple[list[Path], Path]:
    """Generate datapackage.json and SHA256SUMS and return (all_assets, sha256sums_path)."""
    sums_out = sha256sums_path if sha256sums_path is not None else dist_dir / "SHA256SUMS"
    generate_datapackage(
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        out_path=datapackage_path,
        repo=repo,
        version=version,
        base_url=base_url,
    )
    hashed_assets = [
        *core_release_assets(dist_dir, manifest_path, snapshots_path),
        datapackage_path,
    ]
    generate_sha256sums(hashed_assets, sums_out)
    return [*hashed_assets, sums_out], sums_out


def render_release_notes(
    *,
    tag: str,
    assets: list[Path],
    manifest: dict[str, Any],
    repo: str = DEFAULT_REPO,
    digests: dict[str, str] | None = None,
    sizes: dict[str, int] | None = None,
    snapshots: dict[str, Any] | None = None,
    prev_manifest: dict[str, Any] | None = None,
    prev_snapshots: dict[str, Any] | None = None,
) -> str:
    """Render GitHub Release notes listing data changes, assets, digests, URLs, and licences."""
    outputs = manifest.get("outputs", {})
    dl_base = _release_download_base_url(repo=repo, tag=tag)
    lines = [
        f"## OSGB Grids Plus {tag}",
        "",
        "British National Grid (`EPSG:27700`, `OSGB36`) datasets across the Great Britain 12NM extent.",
        "This release follows bare CalVer (`YYYY.0M.MICRO`).",
        "",
    ]
    if prev_manifest is not None and prev_snapshots is not None and snapshots is not None:
        lines.extend(["### What changed in the data", ""])
        if has_meaningful_data_diff(prev_manifest, manifest, prev_snapshots, snapshots):
            lines.extend(
                [
                    "- **What changed:** One or more **Boundary Snapshot** or boundary cache SHA-256 hashes changed since the previous **Latest** release.",
                    "- **Why:** Aligns published **Grid Tiles** and **Administrative Bridge** tables with updated upstream UK boundaries.",
                    "",
                    render_data_diff_markdown(prev_manifest, manifest, prev_snapshots, snapshots),
                    "",
                ]
            )
        else:
            lines.extend(
                [
                    "- **What changed:** No **Boundary Snapshot** or boundary cache SHA-256 hashes changed since the previous **Latest** release (rebuild or metadata update).",
                    "- **Why:** Keeps published files, metadata, and checksums current with this repository state.",
                    "",
                ]
            )
    lines.extend(
        [
            "| Asset | Rows | Size | SHA-256 | Licence | Download |",
            "| --- | ---: | ---: | --- | --- | --- |",
        ]
    )
    for asset in assets:
        row_key = _asset_row_key(asset.name)
        rows_label = _fmt_int(outputs.get(row_key, {}).get("rows")) if row_key else "—"
        size_bytes = (
            sizes[asset.name] if sizes is not None and asset.name in sizes else asset.stat().st_size
        )
        size_label = _fmt_bytes(size_bytes)
        digest = (
            digests[asset.name]
            if digests is not None and asset.name in digests
            else sha256_file(asset)
        )
        licence_label = asset_licence_label(asset.name)
        url = f"{dl_base}/{asset.name}"
        lines.append(
            f"| `{asset.name}` | {rows_label} | {size_label} | `{digest}` | {licence_label} | {url} |"
        )
    upstream_licences = _upstream_licences()
    upstream_licence_text = " and ".join(
        f"`{licence}` ({LICENCE_DEFS[licence]['title']})" for licence in upstream_licences
    )
    upstream_non_grid_assets = [
        asset.filename
        for asset in RELEASE_ASSETS
        if asset.key not in GRID_LAYER_ORDER
        and any(licence in asset.licences for licence in upstream_licences)
    ]
    upstream_has_grid_layers = any(
        asset.key in GRID_LAYER_ORDER
        and any(licence in asset.licences for licence in upstream_licences)
        for asset in RELEASE_ASSETS
    )
    upstream_example_parts = []
    if upstream_non_grid_assets:
        upstream_example_parts.append(fmt_code_list(upstream_non_grid_assets))
    if upstream_has_grid_layers:
        upstream_example_parts.append("**Grid Tile** layers")
    upstream_example_text = ", ".join(upstream_example_parts)
    upstream_example_clause = f" ({upstream_example_text})" if upstream_example_text else ""
    vice_county_asset_text = fmt_code_list(
        [asset.filename for asset in RELEASE_ASSETS if VICE_COUNTY_LICENCE in asset.licences]
    )
    lines.extend(
        [
            "",
            "### Licences",
            "",
            "- **Pipeline code:** `MIT` (`LICENSE`).",
            f"- **Compiled and derived datasets:** `{DEFAULT_DATA_LICENCE}` ({LICENCE_DEFS[DEFAULT_DATA_LICENCE]['title']}; `LICENSES/{DEFAULT_DATA_LICENCE}.txt`).",
            f"- **Upstream boundary data:** {upstream_licence_text} for Crown, ONS, and devolved sources{upstream_example_clause}; `{VICE_COUNTY_LICENCE}` ({LICENCE_DEFS[VICE_COUNTY_LICENCE]['title']}) exclusively for the standalone {vice_county_asset_text} assets.",
            f"- See [`NOTICE`](https://github.com/{repo}/blob/main/NOTICE) and [`LICENSES/`](https://github.com/{repo}/tree/main/LICENSES) for full texts and attributions.",
            "",
            "Verify downloads with `sha256sum -c SHA256SUMS`.",
            "",
            f"For pipeline, code, and documentation changes, see [`CHANGELOG.md`](https://github.com/{repo}/blob/main/CHANGELOG.md).",
            "",
            term_key_markdown(repo),
        ]
    )
    return "\n".join(lines) + "\n"


def _bare_digest(value: Any) -> str | None:
    if not isinstance(value, str) or not value:
        return None
    return value.lower().removeprefix("sha256:")


def _expected_promotion_digests(manifest_path: Path, snapshots_path: Path) -> dict[str, str]:
    manifest = json.loads(manifest_path.read_text())
    store = BoundarySnapshotStore(WorkspacePaths())
    snapshots = store.load_index(snapshots_path)
    expected: dict[str, str] = {}

    def _record(name: str, digest: Any, label: str) -> None:
        if not isinstance(digest, str) or not digest:
            raise ValueError(f"missing {label} digest in checked-out metadata")
        normalized = digest.lower()
        existing = expected.get(name)
        if existing is not None and existing != normalized:
            raise ValueError(f"conflicting expected digests for asset {name}")
        expected[name] = normalized

    boundary_cache = manifest.get("boundary_cache")
    if not isinstance(boundary_cache, dict):
        raise ValueError(f"checked-out metadata file {manifest_path} is missing boundary_cache")
    cache_path = boundary_cache.get("path")
    if not isinstance(cache_path, str) or not cache_path:
        raise ValueError("checked-out metadata is missing boundary_cache.path")
    _record(Path(cache_path).name, boundary_cache.get("sha256"), "boundary_cache.sha256")
    sources_path = boundary_cache.get("boundary_sources_path")
    if not isinstance(sources_path, str) or not sources_path:
        raise ValueError("checked-out metadata is missing boundary_cache.boundary_sources_path")
    _record(
        Path(sources_path).name,
        boundary_cache.get("boundary_sources_sha256"),
        "boundary_cache.boundary_sources_sha256",
    )

    snapshots_file = store.workspace.resolve_path(snapshots_path)
    for domain in snapshots.get("domains", {}):
        for kind, meta_loader in (
            ("intact", store.intact_meta),
            ("subdivided", store.subdivided_meta),
        ):
            meta = meta_loader(snapshots, domain)
            filename = meta.get("filename")
            if not isinstance(filename, str) or not filename:
                raw_path = meta.get("path")
                if not isinstance(raw_path, str) or not raw_path:
                    raise ValueError(f"Domain {domain!r} is missing {kind} filename")
                filename = Path(raw_path).name
            digest = store.snapshot_sha256(meta, domain=domain, kind=kind)
            _record(filename, digest, f"{domain}.{kind}.sha256")
    _record(
        ENRICHMENT_SNAPSHOTS_ASSET_NAME,
        sha256_file(snapshots_file),
        "snapshot index",
    )
    return expected


def promote_staging(
    *,
    manifest_path: Path = Path(MANIFEST_ASSET_NAME),
    snapshots_path: Path = Path(ENRICHMENT_SNAPSHOTS_ASSET_NAME),
    staging_tag: str = STAGING_RELEASE_TAG,
    target_tag: str = RELEASE_TAG,
    repo: str = DEFAULT_REPO,
    adapter: GitHubAdapter | None = None,
) -> dict[str, Any]:
    """Promote allowlisted staged Release Assets to the production cache release."""
    expected = _expected_promotion_digests(manifest_path, snapshots_path)
    github = adapter if adapter is not None else GitHubCLIAdapter(repo=repo)
    staging_list = github.list_release_assets(staging_tag)
    target_list = github.list_release_assets(target_tag)
    staging_assets = {str(asset["name"]): asset for asset in (staging_list or [])}
    target_digests = {
        str(asset["name"]): _bare_digest(asset.get("digest")) for asset in (target_list or [])
    }
    ignored = sorted(name for name in staging_assets if name not in expected)

    errors: list[str] = []
    skipped: list[str] = []
    verify_without_upload: set[str] = set()
    promote_after_verify: set[str] = set()
    for name in sorted(expected):
        exp = expected[name]
        staged = staging_assets.get(name)
        target_digest = target_digests.get(name)
        if staged is None:
            if target_digest == exp:
                skipped.append(name)
            else:
                errors.append(
                    f"missing expected staged asset {name}: expected {exp}, "
                    f"target digest {target_digest or 'absent'}"
                )
            continue
        staged_digest = _bare_digest(staged.get("digest"))
        if staged_digest is not None and staged_digest != exp:
            errors.append(
                f"digest mismatch for {name}: expected {exp}, staging has {staged_digest}"
            )
            continue
        if target_digest == exp:
            skipped.append(name)
            if staged_digest is None:
                verify_without_upload.add(name)
        else:
            promote_after_verify.add(name)

    if errors:
        raise RuntimeError("Promotion validation failed: " + "; ".join(errors))

    promoted: list[str] = []
    download_names = sorted(verify_without_upload | promote_after_verify)
    if download_names:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_root = Path(tmpdir)
            downloaded: dict[str, Path] = {}
            for name in download_names:
                asset = staging_assets[name]
                url = asset.get("browser_download_url")
                if not isinstance(url, str) or not url:
                    raise RuntimeError(f"missing download URL for staged asset {name}")
                dst = tmp_root / name
                print(f"Downloading staged {name} from {staging_tag}...", flush=True)
                github.download_release_asset(url, dst)
                actual = sha256_file(dst)
                if actual != expected[name]:
                    errors.append(
                        f"digest mismatch for {name}: expected {expected[name]}, actual {actual}"
                    )
                    continue
                downloaded[name] = dst
            if errors:
                raise RuntimeError("Promotion validation failed: " + "; ".join(errors))
            upload_paths = [downloaded[name] for name in sorted(promote_after_verify)]
            if upload_paths:
                github.upload_release_assets(upload_paths, release_tag=target_tag)
                promoted = [path.name for path in upload_paths]

    if staging_list is not None:
        try:
            deleted = github.delete_release(staging_tag)
        except Exception as exc:
            raise RuntimeError(
                f"Promotion succeeded but cleanup of Staging Release {staging_tag} failed: {exc}"
            ) from exc
        if not deleted:
            raise RuntimeError(
                f"Promotion succeeded but Staging Release {staging_tag} was not deleted"
            )
    status = "no_staging_release" if staging_list is None else "ok"
    return {
        "status": status,
        "promoted": promoted,
        "skipped": sorted(skipped),
        "ignored": ignored,
    }


def _json_differences(expected: Any, actual: Any, path: str) -> list[str]:
    if isinstance(expected, dict) and isinstance(actual, dict):
        diffs: list[str] = []
        for key in sorted(set(expected) | set(actual)):
            child = f"{path}.{key}"
            if key not in expected:
                diffs.append(f"{child}: missing in committed metadata (rebuilt={actual[key]!r})")
            elif key not in actual:
                diffs.append(f"{child}: missing in rebuilt metadata (committed={expected[key]!r})")
            else:
                diffs.extend(_json_differences(expected[key], actual[key], child))
        return diffs
    if expected != actual:
        return [f"{path}: committed={expected!r} != rebuilt={actual!r}"]
    return []


def check_release_drift(
    *,
    committed_manifest_path: Path,
    committed_datapackage_path: Path,
    manifest_path: Path = Path(MANIFEST_ASSET_NAME),
    snapshots_path: Path = Path(ENRICHMENT_SNAPSHOTS_ASSET_NAME),
    dist_dir: Path = Path("dist"),
    datapackage_path: Path = Path("datapackage.json"),
) -> None:
    """Fail if rebuilt root metadata or core Release Asset hashes differ from committed copies."""
    for path in (
        committed_manifest_path,
        committed_datapackage_path,
        manifest_path,
        snapshots_path,
        datapackage_path,
    ):
        if not path.exists():
            raise FileNotFoundError(f"Missing metadata file: {path}")
    committed_manifest_bytes = committed_manifest_path.read_bytes()
    rebuilt_manifest_bytes = manifest_path.read_bytes()
    committed_manifest = json.loads(committed_manifest_bytes)
    rebuilt_manifest = json.loads(rebuilt_manifest_bytes)
    errors: list[str] = []
    manifest_label = manifest_path.name
    if committed_manifest != rebuilt_manifest:
        errors.extend(_json_differences(committed_manifest, rebuilt_manifest, manifest_label))
    elif committed_manifest_bytes != rebuilt_manifest_bytes:
        errors.append(
            f"{manifest_label}: committed sha256 {sha256_file(committed_manifest_path)} "
            f"!= rebuilt sha256 {sha256_file(manifest_path)}"
        )

    committed_datapackage_bytes = committed_datapackage_path.read_bytes()
    rebuilt_datapackage_bytes = datapackage_path.read_bytes()
    committed_datapackage = json.loads(committed_datapackage_bytes)
    rebuilt_datapackage = json.loads(rebuilt_datapackage_bytes)
    datapackage_label = datapackage_path.name
    if committed_datapackage != rebuilt_datapackage:
        errors.extend(
            _json_differences(committed_datapackage, rebuilt_datapackage, datapackage_label)
        )
    elif committed_datapackage_bytes != rebuilt_datapackage_bytes:
        errors.append(
            f"{datapackage_label}: committed sha256 "
            f"{sha256_file(committed_datapackage_path)} "
            f"!= rebuilt sha256 {sha256_file(datapackage_path)}"
        )

    assets = {
        path.name: path for path in core_release_assets(dist_dir, manifest_path, snapshots_path)
    }
    asset_facts: dict[str, tuple[str, int] | None] = {}

    def _asset_facts(name: str) -> tuple[str, int] | None:
        if name not in asset_facts:
            asset_path = assets.get(name)
            if asset_path is None or not asset_path.exists():
                asset_facts[name] = None
            else:
                asset_facts[name] = (sha256_file(asset_path), asset_path.stat().st_size)
        return asset_facts[name]

    committed_outputs = committed_manifest.get("outputs", {})
    for spec in RELEASE_ASSETS:
        if spec.location != "dist":
            continue
        entry = committed_outputs.get(spec.key, {}) if isinstance(committed_outputs, dict) else {}
        expected = entry.get("sha256") if isinstance(entry, dict) else None
        facts = _asset_facts(spec.filename)
        if facts is None:
            errors.append(f"missing core asset {spec.filename}: expected {expected or 'present'}")
            continue
        actual, actual_size = facts
        if not isinstance(expected, str) or not expected:
            errors.append(f"{spec.filename}: missing committed outputs.{spec.key}.sha256")
        elif actual != expected.lower():
            errors.append(
                f"core asset {spec.filename} output drift: committed {expected} != rebuilt {actual}"
            )
        expected_size = entry.get("size_bytes") if isinstance(entry, dict) else None
        if expected_size is not None and expected_size != actual_size:
            errors.append(
                f"core asset {spec.filename} size drift: "
                f"committed {expected_size} != rebuilt {actual_size}"
            )

    resources = committed_datapackage.get("resources")
    if not isinstance(resources, list):
        errors.append(f"{datapackage_label}: missing resources list")
        resources = []
    resource_by_name: dict[str, dict[str, Any]] = {}
    for resource in resources:
        if not isinstance(resource, dict):
            errors.append(f"{datapackage_label}: invalid resource {resource!r}")
            continue
        url = resource.get("path")
        if not isinstance(url, str) or "/" not in url:
            errors.append(f"{datapackage_label}: invalid resource path {url!r}")
            continue
        name = url.rsplit("/", 1)[-1]
        if name in resource_by_name:
            errors.append(f"{datapackage_label}: duplicate resource {name}")
            continue
        resource_by_name[name] = resource
        if name not in assets:
            errors.append(f"{datapackage_label}: unexpected core asset {name}")
    for name in sorted(set(assets) - set(resource_by_name)):
        errors.append(f"{datapackage_label}: missing core asset {name}")
    for name, resource in sorted(resource_by_name.items()):
        if name not in assets:
            continue
        expected_hash = _bare_digest(resource.get("hash"))
        facts = _asset_facts(name)
        if facts is None:
            errors.append(f"missing core asset {name}: expected {expected_hash or 'present'}")
            continue
        actual_hash, actual_bytes = facts
        if expected_hash is None:
            errors.append(f"{datapackage_label} {name}: missing sha256 hash")
        elif actual_hash != expected_hash:
            errors.append(
                f"core asset {name} datapackage drift: "
                f"committed {expected_hash} != rebuilt {actual_hash}"
            )
        expected_bytes = resource.get("bytes")
        if expected_bytes != actual_bytes:
            errors.append(
                f"core asset {name} size drift: "
                f"committed {expected_bytes} != rebuilt {actual_bytes}"
            )

    if errors:
        raise RuntimeError("Root metadata drift: " + "; ".join(errors))


def publish_calver_release(
    *,
    tag: str,
    repo: str = DEFAULT_REPO,
    dist_dir: Path = Path("dist"),
    manifest_path: Path = Path(MANIFEST_ASSET_NAME),
    snapshots_path: Path = Path(ENRICHMENT_SNAPSHOTS_ASSET_NAME),
    datapackage_path: Path = Path("datapackage.json"),
    sha256sums_path: Path | None = None,
    prev_manifest_path: Path | None = None,
    prev_snapshots_path: Path | None = None,
    committed_manifest_path: Path | None = None,
    committed_datapackage_path: Path | None = None,
    dry_run: bool = False,
    adapter: GitHubAdapter | None = None,
) -> str:
    """Publish a bare CalVer GitHub Release marked Latest, or return rendered notes if dry_run."""
    sums_path = sha256sums_path if sha256sums_path is not None else dist_dir / "SHA256SUMS"
    core_assets = core_release_assets(dist_dir, manifest_path, snapshots_path)
    missing = [str(p) for p in core_assets if not p.exists()]
    if missing:
        raise FileNotFoundError(f"Missing release asset(s): {missing}")
    if (committed_manifest_path is None) != (committed_datapackage_path is None):
        raise ValueError(
            "committed_manifest_path and committed_datapackage_path must be provided together"
        )
    if committed_manifest_path is not None and committed_datapackage_path is not None:
        check_release_drift(
            committed_manifest_path=committed_manifest_path,
            committed_datapackage_path=committed_datapackage_path,
            manifest_path=manifest_path,
            snapshots_path=snapshots_path,
            dist_dir=dist_dir,
            datapackage_path=datapackage_path,
        )

    if not (datapackage_path.exists() and sums_path.exists()):
        if dry_run:
            missing_meta = [str(p) for p in (datapackage_path, sums_path) if not p.exists()]
            raise FileNotFoundError(f"Missing pre-generated metadata file(s): {missing_meta}")
        generate_metadata(
            dist_dir=dist_dir,
            manifest_path=manifest_path,
            snapshots_path=snapshots_path,
            datapackage_path=datapackage_path,
            sha256sums_path=sums_path,
            repo=repo,
        )

    pinned_package = _build_datapackage(
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        repo=repo,
        base_url=_release_download_base_url(repo=repo, tag=tag),
    )
    pinned_text = _render_datapackage(pinned_package)
    pinned_bytes = pinned_text.encode("utf-8")
    release_digests = {
        **{path.name: sha256_file(path) for path in core_assets},
        datapackage_path.name: hashlib.sha256(pinned_bytes).hexdigest(),
    }
    release_sums_text = _sha256sums_text(release_digests)
    release_sums_bytes = release_sums_text.encode("utf-8")
    digests = {
        **release_digests,
        sums_path.name: hashlib.sha256(release_sums_bytes).hexdigest(),
    }
    sizes = {
        datapackage_path.name: len(pinned_bytes),
        sums_path.name: len(release_sums_bytes),
    }
    manifest = json.loads(manifest_path.read_text())
    snapshots = json.loads(snapshots_path.read_text()) if snapshots_path.exists() else None
    prev_manifest = (
        json.loads(prev_manifest_path.read_text())
        if prev_manifest_path is not None and prev_manifest_path.exists()
        else None
    )
    prev_snapshots = (
        json.loads(prev_snapshots_path.read_text())
        if prev_snapshots_path is not None and prev_snapshots_path.exists()
        else None
    )
    notes = render_release_notes(
        tag=tag,
        assets=[*core_assets, datapackage_path, sums_path],
        manifest=manifest,
        repo=repo,
        digests=digests,
        sizes=sizes,
        snapshots=snapshots,
        prev_manifest=prev_manifest,
        prev_snapshots=prev_snapshots,
    )
    if dry_run:
        return notes

    release_dir = dist_dir / "release" / tag
    release_dp_path = release_dir / datapackage_path.name
    release_sums_path = release_dir / sums_path.name
    atomic_write_text(release_dp_path, pinned_text)
    atomic_write_text(release_sums_path, release_sums_text)
    assets = [*core_assets, release_dp_path, release_sums_path]
    github = adapter if adapter is not None else GitHubCLIAdapter(repo=repo)
    return github.publish_latest_release(tag=tag, notes=notes, assets=assets)
