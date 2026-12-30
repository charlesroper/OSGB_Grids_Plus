#!/usr/bin/env -S uv run
"""Probe upstream geospatial endpoints for changes before running full Boundary Snapshot downloads."""

from __future__ import annotations

import argparse
import json
import sys
import urllib.parse
import urllib.request
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from boundary_snapshots import BoundarySnapshotStore, Enrichment
from fetch_boundaries import MARINE_SOURCES, OS_BDLINE_API
from pipeline_common import WorkspacePaths


@dataclass(frozen=True)
class ProbeResult:
    target: str
    kind: str
    changed: bool
    status: str
    detail: str


@dataclass(frozen=True)
class UpstreamCheckReport:
    checked_at: str
    forced: bool
    has_changes: bool
    boundaries_changed: bool
    changed_domains: list[str]
    probes: list[ProbeResult]
    probe_errors: list[dict[str, str]]


def default_fetch_json(url: str) -> Any:
    """Fetch and decode JSON from an upstream HTTP(S) endpoint."""
    with urllib.request.urlopen(url, timeout=30) as resp:
        return json.loads(resp.read())


def _parse_iso_utc(value: str | None) -> datetime | None:
    if not value:
        return None
    dt = datetime.fromisoformat(value)
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


def _arcgis_layer_info_url(query_url: str) -> str:
    base = query_url[:-6] if query_url.endswith("/query") else query_url.rstrip("/")
    return f"{base}?f=json"


def _arcgis_count_url(query_url: str, where: str | None) -> str:
    params = urllib.parse.urlencode(
        {"where": where or "1=1", "returnCountOnly": "true", "f": "json"}
    )
    return f"{query_url}?{params}"


def _probe_arcgis_sources(
    sources: list[tuple[str, str | None]],
    *,
    baseline_iso: str | None,
    expected_count: int | None,
    fetch_json: Callable[[str], Any],
) -> tuple[bool, str, str]:
    baseline_dt = _parse_iso_utc(baseline_iso)
    if baseline_dt is None:
        return True, "missing_baseline", "missing baseline fetched_at timestamp"

    newest_edit: datetime | None = None
    missing_editing_info = False
    total_count = 0

    for query_url, where in sources:
        layer_meta = fetch_json(_arcgis_layer_info_url(query_url))
        last_edit_ms = (layer_meta.get("editingInfo") or {}).get("lastEditDate")
        if isinstance(last_edit_ms, (int, float)):
            edit_dt = datetime.fromtimestamp(last_edit_ms / 1000.0, tz=timezone.utc)
            if newest_edit is None or edit_dt > newest_edit:
                newest_edit = edit_dt
        else:
            missing_editing_info = True

        if expected_count is not None:
            count_meta = fetch_json(_arcgis_count_url(query_url, where))
            raw_count = count_meta.get("count")
            if raw_count is None:
                raise ValueError(f"ArcGIS count query missing 'count' for {query_url}")
            total_count += int(raw_count)

    if newest_edit is not None and newest_edit > baseline_dt:
        return (
            True,
            "editingInfo_newer",
            f"lastEditDate {newest_edit.isoformat()} > baseline {baseline_dt.isoformat()}",
        )
    if expected_count is not None and total_count != expected_count:
        return (
            True,
            "count_changed",
            f"remote count {total_count} != baseline {expected_count}",
        )
    if missing_editing_info:
        return (
            True,
            "editingInfo_missing",
            "server omitted editingInfo.lastEditDate; flagged for SHA-256 verification",
        )
    edit_str = newest_edit.isoformat() if newest_edit else "n/a"
    count_str = f", count={total_count}" if expected_count is not None else ""
    return False, "unchanged", f"lastEditDate={edit_str}{count_str}"


def _probe_os_boundary_line(
    manifest: dict[str, Any], fetch_json: Callable[[str], Any]
) -> tuple[bool, str, str]:
    baseline_md5 = (
        manifest.get("upstream_sources", {}).get("os_boundary_line", {}).get("upstream_md5")
    )
    meta_list = fetch_json(OS_BDLINE_API)
    if not isinstance(meta_list, list) or not meta_list or "md5" not in meta_list[0]:
        raise ValueError("Unexpected OS Boundary-Line API response shape")
    remote_md5 = str(meta_list[0]["md5"])
    if not baseline_md5:
        return True, "missing_baseline", f"no baseline upstream_md5; remote md5={remote_md5}"
    if remote_md5 != baseline_md5:
        return True, "md5_changed", f"md5 changed: {baseline_md5} -> {remote_md5}"
    return False, "unchanged", f"md5={remote_md5}"


def _gpkg_config_diffs(enrichment: Enrichment, snap: dict[str, Any]) -> list[str]:
    expected_source = (
        OS_BDLINE_API if Path(enrichment.source).name == "bdline_gb.gpkg" else enrichment.source
    )
    expected_layers = list(enrichment.gpkg_layers)
    expected_where = enrichment.where or None

    recorded_sources = snap.get("sources")
    if (
        not isinstance(recorded_sources, list)
        or len(recorded_sources) != 1
        or not isinstance(recorded_sources[0], dict)
    ):
        expected_entry: dict[str, Any] = {"source": expected_source, "layers": expected_layers}
        if expected_where is not None:
            expected_entry["where"] = expected_where
        return [f"sources: recorded {recorded_sources!r} != expected {[expected_entry]!r}"]

    rec = recorded_sources[0]
    diffs: list[str] = []
    if rec.get("source") != expected_source:
        diffs.append(f"source: recorded {rec.get('source')!r} != expected {expected_source!r}")
    if rec.get("layers") != expected_layers:
        diffs.append(f"layers: recorded {rec.get('layers')!r} != expected {expected_layers!r}")
    recorded_where = rec.get("where") or None
    if recorded_where != expected_where:
        diffs.append(f"where: recorded {recorded_where!r} != expected {expected_where!r}")
    return diffs


def _probe_enrichment_domain(
    enrichment: Enrichment,
    snapshot_domains: dict[str, Any],
    *,
    os_changed: bool,
    fetch_json: Callable[[str], Any],
) -> ProbeResult:
    domain = enrichment.domain
    snap = snapshot_domains.get(domain)

    if enrichment.source_type == "gpkg":
        is_os_bdline = Path(enrichment.source).name == "bdline_gb.gpkg"
        if is_os_bdline and os_changed:
            return ProbeResult(
                domain, "domain_gpkg", True, "os_md5_changed", "OS Boundary-Line changed"
            )
        if snap is None:
            return ProbeResult(
                domain, "domain_gpkg", True, "missing_snapshot", "no snapshot index entry"
            )
        config_diffs = _gpkg_config_diffs(enrichment, snap)
        if config_diffs:
            return ProbeResult(
                domain, "domain_gpkg", True, "config_changed", "; ".join(config_diffs)
            )
        detail = "follows OS Boundary-Line md5" if is_os_bdline else "local gpkg config unchanged"
        return ProbeResult(domain, "domain_gpkg", False, "unchanged", detail)

    if snap is None:
        return ProbeResult(
            domain,
            f"domain_{enrichment.source_type}",
            True,
            "missing_snapshot",
            "no snapshot index entry",
        )

    if enrichment.source_type in ("featureserver", "composite"):
        sources = (
            [(s.source, s.where) for s in enrichment.sources]
            if enrichment.source_type == "composite"
            else [(enrichment.source, enrichment.where)]
        )
        expected_count = snap.get("entity_count")
        changed, status, detail = _probe_arcgis_sources(
            sources,
            baseline_iso=snap.get("fetched_at"),
            expected_count=int(expected_count) if isinstance(expected_count, int) else None,
            fetch_json=fetch_json,
        )
        return ProbeResult(domain, f"domain_{enrichment.source_type}", changed, status, detail)

    recorded_sources = snap.get("sources") or []
    recorded_url = recorded_sources[0].get("source") if recorded_sources else None
    if recorded_url != enrichment.source:
        return ProbeResult(
            domain,
            f"domain_{enrichment.source_type}",
            True,
            "source_url_changed",
            f"{recorded_url!r} -> {enrichment.source!r}",
        )
    return ProbeResult(
        domain,
        f"domain_{enrichment.source_type}",
        False,
        "commit_pinned",
        "pinned source URL unchanged",
    )


def check_all_upstream(
    manifest: dict[str, Any],
    enrichments: list[Enrichment],
    snapshot_index: dict[str, Any],
    *,
    force: bool = False,
    fetch_json: Callable[[str], Any] | None = None,
) -> UpstreamCheckReport:
    """Probe OS Boundary-Line, 0-12NM marine layers, and enrichment Domains for upstream changes."""
    fetcher = default_fetch_json if fetch_json is None else fetch_json
    checked_at = datetime.now(timezone.utc).isoformat()
    if force:
        probes = [
            ProbeResult("os_boundary_line", "boundaries_os", True, "forced", "forced refresh"),
            *(
                ProbeResult(f"marine_{c}", "boundaries_marine", True, "forced", "forced refresh")
                for c in MARINE_SOURCES
            ),
            *(
                ProbeResult(e.domain, f"domain_{e.source_type}", True, "forced", "forced refresh")
                for e in enrichments
            ),
        ]
        return UpstreamCheckReport(
            checked_at=checked_at,
            forced=True,
            has_changes=True,
            boundaries_changed=True,
            changed_domains=[e.domain for e in enrichments],
            probes=probes,
            probe_errors=[],
        )

    probes: list[ProbeResult] = []
    probe_errors: list[dict[str, str]] = []
    boundaries_changed = False
    os_changed = False

    try:
        os_changed, status, detail = _probe_os_boundary_line(manifest, fetcher)
        probes.append(ProbeResult("os_boundary_line", "boundaries_os", os_changed, status, detail))
        if os_changed:
            boundaries_changed = True
    except Exception as exc:
        err = f"{type(exc).__name__}: {exc}"
        probe_errors.append({"target": "os_boundary_line", "error": err})
        probes.append(ProbeResult("os_boundary_line", "boundaries_os", False, "error", err))

    upstream = manifest.get("upstream_sources", {})
    marine_baseline_iso = upstream.get("fetched_at")
    marine_meta = upstream.get("marine_12nm", {})
    for country, cfg in MARINE_SOURCES.items():
        target = f"marine_{country}"
        object_ids = (marine_meta.get(country) or {}).get("object_ids")
        expected_count = len(object_ids) if isinstance(object_ids, list) else None
        try:
            changed, status, detail = _probe_arcgis_sources(
                [(cfg["query_url"], cfg["where"])],
                baseline_iso=marine_baseline_iso,
                expected_count=expected_count,
                fetch_json=fetcher,
            )
            probes.append(ProbeResult(target, "boundaries_marine", changed, status, detail))
            if changed:
                boundaries_changed = True
        except Exception as exc:
            err = f"{type(exc).__name__}: {exc}"
            probe_errors.append({"target": target, "error": err})
            probes.append(ProbeResult(target, "boundaries_marine", False, "error", err))

    snapshot_domains = snapshot_index.get("domains", {})
    changed_domains: list[str] = []
    for enrichment in enrichments:
        try:
            result = _probe_enrichment_domain(
                enrichment,
                snapshot_domains,
                os_changed=os_changed,
                fetch_json=fetcher,
            )
            probes.append(result)
            if result.changed:
                changed_domains.append(enrichment.domain)
        except Exception as exc:
            err = f"{type(exc).__name__}: {exc}"
            probe_errors.append({"target": enrichment.domain, "error": err})
            probes.append(
                ProbeResult(
                    enrichment.domain, f"domain_{enrichment.source_type}", False, "error", err
                )
            )

    return UpstreamCheckReport(
        checked_at=checked_at,
        forced=False,
        has_changes=boundaries_changed or bool(changed_domains),
        boundaries_changed=boundaries_changed,
        changed_domains=changed_domains,
        probes=probes,
        probe_errors=probe_errors,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Check upstream UK agency endpoints for boundary or Domain updates."
    )
    parser.add_argument("--manifest", type=Path, default=None, help="Path to manifest.json")
    parser.add_argument("--registry", type=Path, default=None, help="Path to enrichments.toml")
    parser.add_argument(
        "--snapshots-index",
        type=Path,
        default=None,
        help="Path to enrichment_snapshots.json",
    )
    parser.add_argument(
        "--force", action="store_true", help="Mark all boundaries and Domains for refresh."
    )
    parser.add_argument(
        "--json-out",
        type=Path,
        default=None,
        help="Optional path to write machine-readable UpstreamCheckReport JSON.",
    )
    args = parser.parse_args(argv)

    store = BoundarySnapshotStore(WorkspacePaths())
    manifest_path = args.manifest if args.manifest is not None else store.workspace.manifest_path
    registry_path = args.registry if args.registry is not None else store.workspace.enrichments_path
    index_path = (
        args.snapshots_index
        if args.snapshots_index is not None
        else store.workspace.snapshots_index_path
    )
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
    enrichments = store.load_enrichments(registry_path)
    snapshot_index = store.load_index(index_path)

    report = check_all_upstream(manifest, enrichments, snapshot_index, force=args.force)
    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(asdict(report), indent=2) + "\n")

    print(
        f"Upstream probe ({report.checked_at}): has_changes={report.has_changes}, "
        f"boundaries_changed={report.boundaries_changed}, changed_domains={report.changed_domains}",
        flush=True,
    )
    for probe in report.probes:
        marker = "CHANGED" if probe.changed else probe.status.upper()
        print(f"  {probe.target:<20} [{marker}] {probe.status}: {probe.detail}", flush=True)
    if report.probe_errors:
        print(f"Probe errors ({len(report.probe_errors)}):", file=sys.stderr)
        for item in report.probe_errors:
            print(f"  - {item['target']}: {item['error']}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
