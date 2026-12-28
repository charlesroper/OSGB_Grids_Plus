"""Hugging Face CORS mirror rendering, staging, and sync."""

from __future__ import annotations

import json
import shutil
import tempfile
from pathlib import Path
from typing import Any, Literal

from pipeline_common import (
    BRIDGE_ASSET_NAME,
    DATASET_CRS,
    DEFAULT_DATA_LICENCE,
    DEFAULT_HF_REPO,
    DEFAULT_HF_VICE_COUNTY_REPO,
    DEFAULT_REPO,
    ENRICHMENT_SNAPSHOTS_ASSET_NAME,
    ENTITIES_ASSET_NAME,
    GRID_RESOLUTIONS,
    LICENCE_DEFS,
    MANIFEST_ASSET_NAME,
    RELEASE_ASSETS,
    RELEASE_ASSETS_BY_NAME,
    atomic_write_text,
    fmt_code_list,
    hf_mirror_licences,
    hf_mirror_parquets,
)
from pipeline_common import fmt_int as _fmt_int


def _variant_licences(variant: Literal["permissive", "vice_county"]) -> tuple[str, ...]:
    return tuple(name.removesuffix(".txt") for name in hf_mirror_licences(variant))


def render_hf_dataset_card(
    *,
    variant: Literal["permissive", "vice_county"],
    tag: str,
    repo: str = DEFAULT_REPO,
    hf_repo: str | None = None,
    sibling_hf_repo: str | None = None,
    manifest: dict[str, Any] | None = None,
) -> str:
    """Render a Hugging Face Dataset Card README.md with explicit YAML configs."""
    manifest_data = manifest or {}
    crs = str(manifest_data.get("crs") or DATASET_CRS)
    outputs = manifest_data.get("outputs", {})
    resolution_labels = [spec.label for spec in GRID_RESOLUTIONS]
    resolution_span = f"`{resolution_labels[0]}` to `{resolution_labels[-1]}`"
    permissive_licences = _variant_licences("permissive")
    upstream_licences = tuple(
        licence for licence in permissive_licences if licence != DEFAULT_DATA_LICENCE
    )
    vice_county_licences = _variant_licences("vice_county")
    # shortcut: HF frontmatter accepts one license_name; upgrade if a mirror gains a second upstream licence.
    upstream_licence_text = fmt_code_list(list(upstream_licences))
    vice_county_licence_text = fmt_code_list(list(vice_county_licences))
    upstream_domains_clause = (
        f" (permissive {upstream_licence_text} Domains)" if upstream_licences else ""
    )
    permissive_domains_clause = f" and {upstream_licence_text} Domains" if upstream_licences else ""
    upstream_licence_section_line = ""
    if upstream_licences:
        upstream_entries = ", ".join(
            f"`{licence}` (`LICENSES/{licence}.txt`)" for licence in upstream_licences
        )
        upstream_licence_section_line = f"- Upstream boundary data: {upstream_entries}.\n"
    vice_county_licence_paths = ", ".join(
        f"`LICENSES/{licence}.txt`" for licence in vice_county_licences
    )
    gpkg_names = [
        asset.filename
        for asset in RELEASE_ASSETS
        if asset.fmt == "gpkg" and asset.mirror_target == "github_only"
    ]
    bridge_key = RELEASE_ASSETS_BY_NAME[BRIDGE_ASSET_NAME].key
    entities_key = RELEASE_ASSETS_BY_NAME[ENTITIES_ASSET_NAME].key
    tags = [
        "geospatial",
        "geoparquet",
        "british-national-grid",
        "osgb",
        "osgb36",
        "epsg-27700",
        "great-britain",
    ]
    if variant == "permissive":
        resolved_hf_repo = hf_repo or DEFAULT_HF_REPO
        resolved_sibling = sibling_hf_repo or DEFAULT_HF_VICE_COUNTY_REPO
        parquets = hf_mirror_parquets("permissive")
        pretty_name = f"OSGB Grids Plus — British National Grid ({crs})"
        # HF Hub has no built-in OGL licence tag, so pair CC-BY-4.0 with other + license_name/link.
        licence_yaml = [
            "license:",
            f"  - {DEFAULT_DATA_LICENCE.lower()}",
        ]
        if upstream_licences:
            upstream_licence = upstream_licences[0]
            licence_yaml.extend(
                [
                    "  - other",
                    f"license_name: {upstream_licence.lower()}",
                    f"license_link: {json.dumps(LICENCE_DEFS[upstream_licence]['path'])}",
                ]
            )
        summary = (
            f"CORS-enabled Parquet mirror of OSGB Grids Plus release `{tag}` "
            f"({crs}, OSGB36) across the Great Britain 12NM extent. "
            f"Includes all **Grid Tile** layers ({resolution_span}), the permissive "
            f"`{bridge_key}` table{upstream_domains_clause}, and the factual "
            f"`{entities_key}` lookup catalogue."
        )
        licence_section = (
            f"- Compiled and derived datasets: `{DEFAULT_DATA_LICENCE}` (`LICENSES/{DEFAULT_DATA_LICENCE}.txt`).\n"
            f"{upstream_licence_section_line}"
            f"- {vice_county_licence_text} Watsonian vice-county rows are published separately in "
            f"[`{resolved_sibling}`](https://huggingface.co/datasets/{resolved_sibling})."
        )
    elif variant == "vice_county":
        resolved_hf_repo = hf_repo or DEFAULT_HF_VICE_COUNTY_REPO
        resolved_sibling = sibling_hf_repo or DEFAULT_HF_REPO
        parquets = hf_mirror_parquets("vice_county")
        pretty_name = f"OSGB Grids Plus — Watsonian Vice-Counties ({crs})"
        tags.append("vice-counties")
        licence_yaml = [f"license: {vice_county_licences[0].lower().removesuffix('-only')}"]
        summary = (
            f"CORS-enabled Parquet mirror of the standalone {vice_county_licence_text} Watsonian "
            f"vice-county **Administrative Bridge** from OSGB Grids Plus release `{tag}` "
            f"({crs}, OSGB36)."
        )
        licence_section = (
            f"- Upstream vice-county boundaries (Biological Records Centre): {vice_county_licence_text} "
            f"({vice_county_licence_paths}).\n"
            f"- Permissive **Grid Tile** layers{permissive_domains_clause} are published "
            f"separately in [`{resolved_sibling}`](https://huggingface.co/datasets/{resolved_sibling})."
        )
    else:
        raise ValueError(f"Unsupported HF dataset card variant: {variant!r}")

    yaml_lines = [
        "---",
        f"pretty_name: {json.dumps(pretty_name)}",
        *licence_yaml,
        "tags:",
        *(f"  - {t}" for t in tags),
        "configs:",
    ]
    for idx, filename in enumerate(parquets):
        cfg_name = filename.removesuffix(".parquet")
        yaml_lines.append(f"  - config_name: {cfg_name}")
        if idx == 0:
            yaml_lines.append("    default: true")
        yaml_lines.extend(
            [
                "    data_files:",
                "      - split: train",
                f"        path: {json.dumps(filename)}",
            ]
        )
    yaml_lines.append("---")

    resolve_base = f"https://huggingface.co/datasets/{resolved_hf_repo}/resolve/main"
    table_lines = [
        "| File | Rows | CORS URL (`main`) |",
        "| --- | ---: | --- |",
    ]
    for filename in parquets:
        row_key = filename.removesuffix(".parquet")
        rows_label = _fmt_int(outputs.get(row_key, {}).get("rows"))
        table_lines.append(f"| `{filename}` | {rows_label} | `{resolve_base}/{filename}` |")

    body_lines = [
        "",
        f"# {pretty_name}",
        "",
        summary,
        "",
        f"- **Canonical release:** [`{tag}`](https://github.com/{repo}/releases/tag/{tag}) (GitHub Releases is the canonical source of truth; desktop GeoPackages {fmt_code_list(gpkg_names)} and raw **Boundary Snapshot** caches live on GitHub Releases only).",
        f"- **Pinned mirror tag:** `{tag}` (`.../resolve/{tag}/<file>.parquet`).",
        f"- **Repository:** https://github.com/{repo}",
        "",
        "## Files",
        "",
        *table_lines,
        "",
        "## Licences",
        "",
        licence_section,
        "",
        "See `NOTICE` for full attribution statements and `SHA256SUMS` for canonical release checksums.",
        "",
    ]
    return "\n".join([*yaml_lines, *body_lines])


def stage_hf_repo(
    *,
    variant: Literal["permissive", "vice_county"],
    tag: str,
    stage_dir: Path,
    dist_dir: Path = Path("dist"),
    manifest_path: Path = Path(MANIFEST_ASSET_NAME),
    snapshots_path: Path = Path(ENRICHMENT_SNAPSHOTS_ASSET_NAME),
    datapackage_path: Path = Path("datapackage.json"),
    sha256sums_path: Path | None = None,
    notice_path: Path = Path("NOTICE"),
    licences_dir: Path = Path("LICENSES"),
    repo: str = DEFAULT_REPO,
    hf_repo: str | None = None,
    sibling_hf_repo: str | None = None,
) -> list[Path]:
    """Copy an explicit licence-scoped allowlist of release files and README.md into stage_dir."""
    sums_path = sha256sums_path if sha256sums_path is not None else dist_dir / "SHA256SUMS"
    meta_copies: list[tuple[Path, str]] = [
        (manifest_path, MANIFEST_ASSET_NAME),
        (snapshots_path, ENRICHMENT_SNAPSHOTS_ASSET_NAME),
        (sums_path, "SHA256SUMS"),
        (notice_path, "NOTICE"),
    ]
    if variant == "permissive":
        parquets = hf_mirror_parquets("permissive")
        licences = hf_mirror_licences("permissive")
        meta_copies.append((datapackage_path, "datapackage.json"))
    elif variant == "vice_county":
        parquets = hf_mirror_parquets("vice_county")
        licences = hf_mirror_licences("vice_county")
    else:
        raise ValueError(f"Unsupported HF staging variant: {variant!r}")

    copies: list[tuple[Path, Path]] = [
        *((dist_dir / name, stage_dir / name) for name in parquets),
        *((src, stage_dir / dest_name) for src, dest_name in meta_copies),
        *((licences_dir / name, stage_dir / "LICENSES" / name) for name in licences),
    ]
    missing = [str(src) for src, _ in copies if not src.is_file()]
    if missing:
        raise FileNotFoundError(f"Missing file(s) for HF {variant} mirror: {missing}")

    stage_dir.mkdir(parents=True, exist_ok=True)
    staged: list[Path] = []
    for src, dst in copies:
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
        staged.append(dst)

    manifest = json.loads(manifest_path.read_text())
    readme_path = stage_dir / "README.md"
    atomic_write_text(
        readme_path,
        render_hf_dataset_card(
            variant=variant,
            tag=tag,
            repo=repo,
            hf_repo=hf_repo,
            sibling_hf_repo=sibling_hf_repo,
            manifest=manifest,
        ),
    )
    staged.append(readme_path)
    return sorted(staged)


def sync_huggingface_mirror(
    *,
    tag: str,
    token: str | None = None,
    hf_repo: str = DEFAULT_HF_REPO,
    hf_vice_county_repo: str = DEFAULT_HF_VICE_COUNTY_REPO,
    repo: str = DEFAULT_REPO,
    dist_dir: Path = Path("dist"),
    manifest_path: Path = Path(MANIFEST_ASSET_NAME),
    snapshots_path: Path = Path(ENRICHMENT_SNAPSHOTS_ASSET_NAME),
    datapackage_path: Path = Path("datapackage.json"),
    sha256sums_path: Path | None = None,
    notice_path: Path = Path("NOTICE"),
    licences_dir: Path = Path("LICENSES"),
    api: Any | None = None,
) -> dict[str, Any]:
    """Stage and upload both Hugging Face Datasets mirrors and create matching CalVer tags."""
    if api is None:
        from huggingface_hub import HfApi

        api = HfApi(token=token)

    targets: tuple[tuple[Literal["permissive", "vice_county"], str, str], ...] = (
        ("permissive", hf_repo, hf_vice_county_repo),
        ("vice_county", hf_vice_county_repo, hf_repo),
    )
    repos_report: dict[str, dict[str, Any]] = {}
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_root = Path(tmpdir)
        # Stage both repos before any API mutation so missing inputs cannot leave a half-synced release.
        staged_targets: list[
            tuple[Literal["permissive", "vice_county"], str, Path, list[Path]]
        ] = []
        for variant, target_repo, sibling_repo in targets:
            stage_dir = tmp_root / variant
            staged = stage_hf_repo(
                variant=variant,
                tag=tag,
                stage_dir=stage_dir,
                dist_dir=dist_dir,
                manifest_path=manifest_path,
                snapshots_path=snapshots_path,
                datapackage_path=datapackage_path,
                sha256sums_path=sha256sums_path,
                notice_path=notice_path,
                licences_dir=licences_dir,
                repo=repo,
                hf_repo=target_repo,
                sibling_hf_repo=sibling_repo,
            )
            staged_targets.append((variant, target_repo, stage_dir, staged))

        for variant, target_repo, stage_dir, staged in staged_targets:
            api.create_repo(repo_id=target_repo, repo_type="dataset", exist_ok=True)
            commit = api.upload_folder(
                repo_id=target_repo,
                folder_path=str(stage_dir),
                commit_message=f"chore(release): sync {tag}",
                repo_type="dataset",
            )
            commit_oid = getattr(commit, "oid", None)
            tag_kwargs: dict[str, Any] = {
                "tag": tag,
                "tag_message": f"Mirror of GitHub Release {tag}",
                "repo_type": "dataset",
                "exist_ok": True,
            }
            if commit_oid:
                tag_kwargs["revision"] = commit_oid
            api.create_tag(target_repo, **tag_kwargs)
            repos_report[target_repo] = {
                "variant": variant,
                "tag": tag,
                "url": f"https://huggingface.co/datasets/{target_repo}",
                "files": [p.relative_to(stage_dir).as_posix() for p in staged],
            }
    return {"status": "synced", "tag": tag, "repos": repos_report}
