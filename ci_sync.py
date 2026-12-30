#!/usr/bin/env -S uv run
"""CLI router for OSGB Grids Plus CI helpers."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from ci_helpers import ci_reporting, hf_mirror, release_packaging
from github_adapter import GitHubAdapter, GitHubCLIAdapter
from pipeline_common import (
    DEFAULT_HF_REPO,
    DEFAULT_HF_VICE_COUNTY_REPO,
    DEFAULT_REPO,
    RELEASE_TAG,
    STAGING_RELEASE_TAG,
)


def main(argv: list[str] | None = None, *, adapter: GitHubAdapter | None = None) -> int:
    parser = argparse.ArgumentParser(description="CI helper commands for OSGB Grids Plus.")
    sub = parser.add_subparsers(dest="command", required=True)

    diff_p = sub.add_parser("diff-summary", help="Generate STE-80 PR body markdown.")
    diff_p.add_argument("--old-manifest", type=Path, required=True)
    diff_p.add_argument("--new-manifest", type=Path, required=True)
    diff_p.add_argument("--old-snapshots", type=Path, required=True)
    diff_p.add_argument("--new-snapshots", type=Path, required=True)
    diff_p.add_argument("--probe-json", type=Path, default=None)
    diff_p.add_argument("--failures-json", type=Path, default=None)
    diff_p.add_argument("--repo", default=DEFAULT_REPO)
    diff_p.add_argument("--branch", default="sync/monthly-boundaries")
    diff_p.add_argument("--staging-tag", default=STAGING_RELEASE_TAG)
    diff_p.add_argument("--out", type=Path, required=True)

    sum_p = sub.add_parser("step-summary", help="Generate STE-80 $GITHUB_STEP_SUMMARY markdown.")
    sum_p.add_argument("--mode", required=True)
    sum_p.add_argument("--status", required=True)
    sum_p.add_argument("--probe-json", type=Path, default=None)
    sum_p.add_argument("--failures-json", type=Path, default=None)
    sum_p.add_argument("--promote-json", type=Path, default=None)
    sum_p.add_argument("--verify-status", default=None)
    sum_p.add_argument("--pr-url", default=None)
    sum_p.add_argument("--alert-url", action="append", dest="alert_urls", default=[])
    sum_p.add_argument("--release-tag", default=None)
    sum_p.add_argument("--release-url", default=None)
    sum_p.add_argument("--extra-md-file", type=Path, default=None)
    sum_p.add_argument("--repo", default=DEFAULT_REPO)
    sum_p.add_argument("--out", type=Path, required=True)

    alert_p = sub.add_parser("alert", help="Create or comment on a deduplicated pipeline-alert.")
    alert_p.add_argument("--repo", default=DEFAULT_REPO)
    alert_p.add_argument("--alert-key", required=True)
    alert_p.add_argument("--title", required=True)
    alert_p.add_argument("--domain", default=None)
    alert_p.add_argument("--stage", required=True)
    alert_p.add_argument("--error-file", type=Path, default=None)
    alert_p.add_argument("--error", default="")
    alert_p.add_argument("--diff-file", type=Path, default=None)
    alert_p.add_argument("--run-url", default="")

    check_diff_p = sub.add_parser(
        "has-data-diff", help="Exit 0 if snapshot or boundary SHA-256 hashes changed, else 1."
    )
    check_diff_p.add_argument("--old-manifest", type=Path, required=True)
    check_diff_p.add_argument("--new-manifest", type=Path, required=True)
    check_diff_p.add_argument("--old-snapshots", type=Path, required=True)
    check_diff_p.add_argument("--new-snapshots", type=Path, required=True)

    cal_p = sub.add_parser("next-calver", help="Compute next bare CalVer YYYY.0M.MICRO tag.")
    cal_p.add_argument("--repo", default=DEFAULT_REPO)

    prom_p = sub.add_parser("promote-staging", help="Promote staged snapshots to boundaries-cache.")
    prom_p.add_argument("--repo", default=DEFAULT_REPO)
    prom_p.add_argument("--manifest", type=Path, default=Path("manifest.json"))
    prom_p.add_argument("--snapshots", type=Path, default=Path("enrichment_snapshots.json"))
    prom_p.add_argument("--staging-tag", default=STAGING_RELEASE_TAG)
    prom_p.add_argument("--target-tag", default=RELEASE_TAG)
    prom_p.add_argument("--json-out", type=Path, default=None)

    cleanup_p = sub.add_parser(
        "cleanup-staging",
        help="Delete the Staging Release after an unmerged sync pull request closes.",
    )
    cleanup_p.add_argument("--repo", default=DEFAULT_REPO)
    cleanup_p.add_argument("--staging-tag", default=STAGING_RELEASE_TAG)
    cleanup_p.add_argument("--json-out", type=Path, default=None)

    meta_p = sub.add_parser(
        "generate-metadata", help="Generate Frictionless datapackage.json and SHA256SUMS."
    )
    meta_p.add_argument("--dist-dir", type=Path, default=Path("dist"))
    meta_p.add_argument("--manifest", type=Path, default=Path("manifest.json"))
    meta_p.add_argument("--snapshots", type=Path, default=Path("enrichment_snapshots.json"))
    meta_p.add_argument("--datapackage-out", type=Path, default=Path("datapackage.json"))
    meta_p.add_argument("--sha256sums-out", type=Path, default=None)
    meta_p.add_argument("--repo", default=DEFAULT_REPO)
    meta_p.add_argument("--version", default=None)
    meta_p.add_argument(
        "--base-url",
        default=None,
        help="Override datapackage resource base URL (for tag-pinned release metadata).",
    )

    drift_p = sub.add_parser(
        "check-release-drift",
        help="Compare rebuilt manifest and core Release Assets with committed root metadata.",
    )
    drift_p.add_argument("--committed-manifest", type=Path, required=True)
    drift_p.add_argument("--committed-datapackage", type=Path, required=True)
    drift_p.add_argument("--manifest", type=Path, default=Path("manifest.json"))
    drift_p.add_argument("--snapshots", type=Path, default=Path("enrichment_snapshots.json"))
    drift_p.add_argument("--dist-dir", type=Path, default=Path("dist"))
    drift_p.add_argument("--datapackage", type=Path, default=Path("datapackage.json"))

    rel_p = sub.add_parser("publish-release", help="Publish bare CalVer release marked Latest.")
    rel_p.add_argument("--tag", required=True)
    rel_p.add_argument("--repo", default=DEFAULT_REPO)
    rel_p.add_argument("--prev-manifest", type=Path, default=None)
    rel_p.add_argument("--prev-snapshots", type=Path, default=None)
    rel_p.add_argument("--committed-manifest", type=Path, default=None)
    rel_p.add_argument("--committed-datapackage", type=Path, default=None)
    rel_p.add_argument("--datapackage", type=Path, default=Path("datapackage.json"))
    rel_p.add_argument("--json-out", type=Path, default=None)
    rel_p.add_argument(
        "--dry-run",
        action="store_true",
        help="Print rendered release notes without creating a release or uploading assets.",
    )

    hf_p = sub.add_parser(
        "sync-huggingface",
        help="Mirror Parquet and metadata assets to dual Hugging Face Datasets repositories.",
    )
    hf_p.add_argument("--tag", required=True)
    hf_p.add_argument("--repo", default=DEFAULT_REPO)
    hf_p.add_argument("--hf-repo", default=DEFAULT_HF_REPO)
    hf_p.add_argument("--hf-vice-county-repo", default=DEFAULT_HF_VICE_COUNTY_REPO)
    hf_p.add_argument("--dist-dir", type=Path, default=Path("dist"))
    hf_p.add_argument("--manifest", type=Path, default=Path("manifest.json"))
    hf_p.add_argument("--snapshots", type=Path, default=Path("enrichment_snapshots.json"))
    hf_p.add_argument("--datapackage", type=Path, default=Path("datapackage.json"))
    hf_p.add_argument("--sha256sums", type=Path, default=None)
    hf_p.add_argument("--notice", type=Path, default=Path("NOTICE"))
    hf_p.add_argument("--licences-dir", type=Path, default=Path("LICENSES"))
    hf_p.add_argument("--json-out", type=Path, default=None)

    args = parser.parse_args(argv)

    if args.command == "diff-summary":
        body = ci_reporting.render_pr_body(
            json.loads(args.old_manifest.read_text()),
            json.loads(args.new_manifest.read_text()),
            json.loads(args.old_snapshots.read_text()),
            json.loads(args.new_snapshots.read_text()),
            probe_report=json.loads(args.probe_json.read_text()) if args.probe_json else None,
            failures=json.loads(args.failures_json.read_text()) if args.failures_json else None,
            repo=args.repo,
            branch=args.branch,
            staging_tag=args.staging_tag,
        )
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(body)
        return 0

    if args.command == "step-summary":
        promote_data = (
            json.loads(args.promote_json.read_text())
            if args.promote_json and args.promote_json.exists()
            else None
        )
        md = ci_reporting.render_step_summary(
            mode=args.mode,
            status=args.status,
            probe_report=(
                json.loads(args.probe_json.read_text())
                if args.probe_json and args.probe_json.exists()
                else None
            ),
            failures=(
                json.loads(args.failures_json.read_text())
                if args.failures_json and args.failures_json.exists()
                else None
            ),
            promoted_assets=promote_data.get("promoted") if promote_data else None,
            skipped_assets=promote_data.get("skipped") if promote_data else None,
            verify_status=args.verify_status,
            pr_url=args.pr_url,
            alert_urls=args.alert_urls or None,
            release_tag=args.release_tag,
            release_url=args.release_url,
            extra_markdown=(
                args.extra_md_file.read_text()
                if args.extra_md_file and args.extra_md_file.exists()
                else None
            ),
            repo=args.repo,
        )
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(md)
        return 0

    if args.command == "alert":
        err_text = args.error_file.read_text() if args.error_file else args.error
        diff_text = args.diff_file.read_text() if args.diff_file and args.diff_file.exists() else ""
        body = ci_reporting.render_alert_body(
            alert_key=args.alert_key,
            title=args.title,
            domain=args.domain,
            stage=args.stage,
            error=err_text or "No error detail captured.",
            diff_text=diff_text,
            run_url=args.run_url,
            repo=args.repo,
        )
        github = adapter if adapter is not None else GitHubCLIAdapter(repo=args.repo)
        url = github.upsert_pipeline_alert(
            alert_key=args.alert_key,
            title=args.title,
            body=body,
        )
        print(url, flush=True)
        return 0

    if args.command == "has-data-diff":
        changed = ci_reporting.has_meaningful_data_diff(
            json.loads(args.old_manifest.read_text()),
            json.loads(args.new_manifest.read_text()),
            json.loads(args.old_snapshots.read_text()),
            json.loads(args.new_snapshots.read_text()),
        )
        return 0 if changed else 1

    if args.command == "next-calver":
        github = adapter if adapter is not None else GitHubCLIAdapter(repo=args.repo)
        tag = release_packaging.compute_next_calver(github.list_release_tags())
        print(tag, flush=True)
        return 0

    if args.command == "promote-staging":
        result = release_packaging.promote_staging(
            manifest_path=args.manifest,
            snapshots_path=args.snapshots,
            staging_tag=args.staging_tag,
            target_tag=args.target_tag,
            repo=args.repo,
            adapter=adapter,
        )
        if args.json_out is not None:
            args.json_out.parent.mkdir(parents=True, exist_ok=True)
            args.json_out.write_text(json.dumps(result, indent=2) + "\n")
        print(json.dumps(result), flush=True)
        return 0

    if args.command == "cleanup-staging":
        github = adapter if adapter is not None else GitHubCLIAdapter(repo=args.repo)
        deleted = github.delete_release(args.staging_tag)
        result = {
            "status": "deleted" if deleted else "no_staging_release",
            "staging_tag": args.staging_tag,
        }
        if args.json_out is not None:
            args.json_out.parent.mkdir(parents=True, exist_ok=True)
            args.json_out.write_text(json.dumps(result, indent=2) + "\n")
        print(json.dumps(result), flush=True)
        return 0

    if args.command == "generate-metadata":
        release_packaging.generate_metadata(
            dist_dir=args.dist_dir,
            manifest_path=args.manifest,
            snapshots_path=args.snapshots,
            datapackage_path=args.datapackage_out,
            sha256sums_path=args.sha256sums_out,
            repo=args.repo,
            version=args.version,
            base_url=args.base_url,
        )
        return 0

    if args.command == "check-release-drift":
        release_packaging.check_release_drift(
            committed_manifest_path=args.committed_manifest,
            committed_datapackage_path=args.committed_datapackage,
            manifest_path=args.manifest,
            snapshots_path=args.snapshots,
            dist_dir=args.dist_dir,
            datapackage_path=args.datapackage,
        )
        print("Root metadata drift check passed.", flush=True)
        return 0

    if args.command == "publish-release":
        result = release_packaging.publish_calver_release(
            tag=args.tag,
            repo=args.repo,
            prev_manifest_path=args.prev_manifest,
            prev_snapshots_path=args.prev_snapshots,
            committed_manifest_path=args.committed_manifest,
            committed_datapackage_path=args.committed_datapackage,
            datapackage_path=args.datapackage,
            dry_run=args.dry_run,
            adapter=adapter,
        )
        if args.json_out is not None:
            args.json_out.parent.mkdir(parents=True, exist_ok=True)
            payload = (
                {"tag": args.tag, "dry_run": True, "url": None}
                if args.dry_run
                else {"tag": args.tag, "url": result}
            )
            args.json_out.write_text(json.dumps(payload, indent=2) + "\n")
        print(result, end="" if args.dry_run else "\n", flush=True)
        return 0

    if args.command == "sync-huggingface":
        result = hf_mirror.sync_huggingface_mirror(
            tag=args.tag,
            token=os.environ.get("HF_TOKEN") or None,
            hf_repo=args.hf_repo,
            hf_vice_county_repo=args.hf_vice_county_repo,
            repo=args.repo,
            dist_dir=args.dist_dir,
            manifest_path=args.manifest,
            snapshots_path=args.snapshots,
            datapackage_path=args.datapackage,
            sha256sums_path=args.sha256sums,
            notice_path=args.notice,
            licences_dir=args.licences_dir,
        )
        if args.json_out is not None:
            args.json_out.parent.mkdir(parents=True, exist_ok=True)
            args.json_out.write_text(json.dumps(result, indent=2) + "\n")
        print(json.dumps(result), flush=True)
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
