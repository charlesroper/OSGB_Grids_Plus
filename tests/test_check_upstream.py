"""Unit tests for check_upstream.py lightweight metadata and count probes."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import boundary_snapshots
import check_upstream
import fetch_boundaries


def _iso_to_ms(ts: str) -> int:
    return int(datetime.fromisoformat(ts).timestamp() * 1000)


def _sample_enrichments() -> list[boundary_snapshots.Enrichment]:
    return [
        boundary_snapshots.Enrichment(
            domain="country",
            name="GB Countries",
            source_type="gpkg",
            source="data/raw/bdline_gb.gpkg",
            raw_parquet=Path("data/raw/country_region.parquet"),
            cache_parquet=Path("data/cache/enrichments/country_subdivided.parquet"),
            code_column="Census_Code",
            name_column="Name",
            layer="country_region",
        ),
        boundary_snapshots.Enrichment(
            domain="county_unitary",
            name="Counties",
            source_type="gpkg",
            source="data/raw/bdline_gb.gpkg",
            raw_parquet=Path("data/raw/county_unitary.parquet"),
            cache_parquet=Path("data/cache/enrichments/county_unitary_subdivided.parquet"),
            code_column="Census_Code",
            name_column="Name",
            layers=("county", "district_borough_unitary"),
        ),
        boundary_snapshots.Enrichment(
            domain="westminster_const",
            name="Constituencies",
            source_type="gpkg",
            source="data/raw/bdline_gb.gpkg",
            raw_parquet=Path("data/raw/westminster_const.parquet"),
            cache_parquet=Path("data/cache/enrichments/westminster_const_subdivided.parquet"),
            code_column="Census_Code",
            name_column="Name",
            layer="westminster_const",
        ),
        boundary_snapshots.Enrichment(
            domain="itl1",
            name="ITL1",
            source_type="featureserver",
            source="https://example.test/itl1/FeatureServer/0/query",
            raw_parquet=Path("data/raw/itl1.parquet"),
            cache_parquet=Path("data/cache/enrichments/itl1_subdivided.parquet"),
            code_column="ITL121CD",
            name_column="ITL121NM",
            where="ITL121CD <> 'TLN'",
        ),
        boundary_snapshots.Enrichment(
            domain="national_park",
            name="National Parks",
            source_type="featureserver",
            source="https://example.test/parks/FeatureServer/0/query",
            raw_parquet=Path("data/raw/national_park.parquet"),
            cache_parquet=Path("data/cache/enrichments/national_park_subdivided.parquet"),
            code_column="NPARK22CD",
            name_column="NPARK22NM",
        ),
        boundary_snapshots.Enrichment(
            domain="national_landscape",
            name="National Landscapes",
            source_type="composite",
            source="",
            raw_parquet=Path("data/raw/national_landscape.parquet"),
            cache_parquet=Path("data/cache/enrichments/national_landscape_subdivided.parquet"),
            code_column="entity_code",
            name_column="entity_name",
            sources=(
                boundary_snapshots.CompositeSource(
                    source="https://example.test/enl/FeatureServer/0/query",
                    code_column="CODE",
                    name_column="NAME",
                    code_prefix="ENL-",
                ),
                boundary_snapshots.CompositeSource(
                    source="https://example.test/snsa/MapServer/3/query",
                    code_column="nsacode",
                    name_column="nsaname",
                    code_prefix="SNSA-",
                ),
            ),
        ),
        boundary_snapshots.Enrichment(
            domain="vice_county",
            name="Vice Counties",
            source_type="shapefile",
            source="https://raw.githubusercontent.com/org/repo/abc123/vc.shp",
            raw_parquet=Path("data/raw/vice_county.parquet"),
            cache_parquet=Path("data/cache/enrichments/vice_county_subdivided.parquet"),
            code_column="VCNUMBER",
            name_column="VCNAME",
        ),
    ]


def _sample_manifest(fetched_at: str = "2026-12-15T03:00:00+00:00") -> dict[str, Any]:
    return {
        "upstream_sources": {
            "fetched_at": fetched_at,
            "os_boundary_line": {"upstream_md5": "md5-baseline"},
            "marine_12nm": {
                "england": {},
                "wales": {},
                "scotland": {"object_ids": [10, 11, 12]},
            },
        }
    }


def _sample_snapshots(fetched_at: str = "2026-12-15T20:00:00+00:00") -> dict[str, Any]:
    return {
        "schema_version": "1.0",
        "domains": {
            "country": {
                "fetched_at": fetched_at,
                "entity_count": 3,
                "sources": [
                    {
                        "source": fetch_boundaries.OS_BDLINE_API,
                        "layers": ["country_region"],
                    }
                ],
            },
            "county_unitary": {
                "fetched_at": fetched_at,
                "entity_count": 207,
                "sources": [
                    {
                        "source": fetch_boundaries.OS_BDLINE_API,
                        "layers": ["county", "district_borough_unitary"],
                    }
                ],
            },
            "westminster_const": {
                "fetched_at": fetched_at,
                "entity_count": 632,
                "sources": [
                    {
                        "source": fetch_boundaries.OS_BDLINE_API,
                        "layers": ["westminster_const"],
                    }
                ],
            },
            "itl1": {"fetched_at": fetched_at, "entity_count": 11},
            "national_park": {"fetched_at": fetched_at, "entity_count": 15},
            "national_landscape": {"fetched_at": fetched_at, "entity_count": 74},
            "vice_county": {
                "fetched_at": fetched_at,
                "entity_count": 111,
                "sources": [{"source": "https://raw.githubusercontent.com/org/repo/abc123/vc.shp"}],
            },
        },
    }


def _baseline_responses(old_ms: int) -> dict[str, Any]:
    responses: dict[str, Any] = {
        fetch_boundaries.OS_BDLINE_API: [{"md5": "md5-baseline", "fileName": "bdline_gpkg_gb.zip"}],
        "https://example.test/itl1/FeatureServer/0?f=json": {
            "editingInfo": {"lastEditDate": old_ms}
        },
        "https://example.test/parks/FeatureServer/0?f=json": {
            "editingInfo": {"lastEditDate": old_ms}
        },
        "https://example.test/enl/FeatureServer/0?f=json": {
            "editingInfo": {"lastEditDate": old_ms}
        },
        "https://example.test/snsa/MapServer/3?f=json": {"editingInfo": {"lastEditDate": old_ms}},
    }
    for country, cfg in fetch_boundaries.MARINE_SOURCES.items():
        layer_url = cfg["query_url"].removesuffix("/query") + "?f=json"
        responses[layer_url] = {"editingInfo": {"lastEditDate": old_ms}}
    return responses


def _make_fetcher(responses: dict[str, Any], counts: dict[str, int]):
    def _fetch(url: str) -> Any:
        if url in responses:
            val = responses[url]
            if isinstance(val, Exception):
                raise val
            return val
        base, _, query = url.partition("?")
        if "returnCountOnly=true" in query:
            if base in counts:
                return {"count": counts[base]}
        raise AssertionError(f"Unexpected probe URL: {url}")

    return _fetch


def test_no_upstream_changes_exits_cleanly():
    old_ms = _iso_to_ms("2026-12-01T00:00:00+00:00")
    responses = _baseline_responses(old_ms)
    counts = {
        fetch_boundaries.MARINE_SOURCES["scotland"]["query_url"]: 3,
        "https://example.test/itl1/FeatureServer/0/query": 11,
        "https://example.test/parks/FeatureServer/0/query": 15,
        "https://example.test/enl/FeatureServer/0/query": 34,
        "https://example.test/snsa/MapServer/3/query": 40,
    }
    report = check_upstream.check_all_upstream(
        _sample_manifest(),
        _sample_enrichments(),
        _sample_snapshots(),
        fetch_json=_make_fetcher(responses, counts),
    )
    assert report.has_changes is False
    assert report.boundaries_changed is False
    assert report.changed_domains == []
    assert report.probe_errors == []


def test_os_md5_change_flags_boundaries_and_all_gpkg_domains():
    old_ms = _iso_to_ms("2026-12-01T00:00:00+00:00")
    responses = _baseline_responses(old_ms)
    responses[fetch_boundaries.OS_BDLINE_API] = [{"md5": "md5-new-release"}]
    counts = {
        fetch_boundaries.MARINE_SOURCES["scotland"]["query_url"]: 3,
        "https://example.test/itl1/FeatureServer/0/query": 11,
        "https://example.test/parks/FeatureServer/0/query": 15,
        "https://example.test/enl/FeatureServer/0/query": 34,
        "https://example.test/snsa/MapServer/3/query": 40,
    }
    report = check_upstream.check_all_upstream(
        _sample_manifest(),
        _sample_enrichments(),
        _sample_snapshots(),
        fetch_json=_make_fetcher(responses, counts),
    )
    assert report.has_changes is True
    assert report.boundaries_changed is True
    assert report.changed_domains == ["country", "county_unitary", "westminster_const"]


def test_gpkg_config_mismatch_flags_config_changed():
    old_ms = _iso_to_ms("2026-12-01T00:00:00+00:00")
    responses = _baseline_responses(old_ms)
    counts = {
        fetch_boundaries.MARINE_SOURCES["scotland"]["query_url"]: 3,
        "https://example.test/itl1/FeatureServer/0/query": 11,
        "https://example.test/parks/FeatureServer/0/query": 15,
        "https://example.test/enl/FeatureServer/0/query": 34,
        "https://example.test/snsa/MapServer/3/query": 40,
    }
    fetcher = _make_fetcher(responses, counts)

    # Layer list change on county_unitary while OS MD5 stays unchanged.
    layer_enrichments = _sample_enrichments()
    layer_enrichments[1] = boundary_snapshots.Enrichment(
        domain="county_unitary",
        name="Counties",
        source_type="gpkg",
        source="data/raw/bdline_gb.gpkg",
        raw_parquet=Path("data/raw/county_unitary.parquet"),
        cache_parquet=Path("data/cache/enrichments/county_unitary_subdivided.parquet"),
        code_column="Census_Code",
        name_column="Name",
        layers=("county",),
    )
    report = check_upstream.check_all_upstream(
        _sample_manifest(), layer_enrichments, _sample_snapshots(), fetch_json=fetcher
    )
    assert report.has_changes is True
    assert report.boundaries_changed is False
    assert report.changed_domains == ["county_unitary"]
    probe = next(p for p in report.probes if p.target == "county_unitary")
    assert probe.changed is True
    assert probe.status == "config_changed"
    assert "layers" in probe.detail
    assert "district_borough_unitary" in probe.detail
    assert "['county']" in probe.detail

    # Where filter change on country while OS MD5 stays unchanged.
    where_enrichments = _sample_enrichments()
    where_enrichments[0] = boundary_snapshots.Enrichment(
        domain="country",
        name="GB Countries",
        source_type="gpkg",
        source="data/raw/bdline_gb.gpkg",
        raw_parquet=Path("data/raw/country_region.parquet"),
        cache_parquet=Path("data/cache/enrichments/country_subdivided.parquet"),
        code_column="Census_Code",
        name_column="Name",
        layer="country_region",
        where="lower(Name) IN ('england', 'wales')",
    )
    report = check_upstream.check_all_upstream(
        _sample_manifest(), where_enrichments, _sample_snapshots(), fetch_json=fetcher
    )
    assert report.has_changes is True
    assert report.changed_domains == ["country"]
    probe = next(p for p in report.probes if p.target == "country")
    assert probe.changed is True
    assert probe.status == "config_changed"
    assert "where" in probe.detail
    assert "england" in probe.detail

    # Source change on westminster_const while OS MD5 stays unchanged.
    source_enrichments = _sample_enrichments()
    source_enrichments[2] = boundary_snapshots.Enrichment(
        domain="westminster_const",
        name="Constituencies",
        source_type="gpkg",
        source="data/raw/custom_constituencies.gpkg",
        raw_parquet=Path("data/raw/westminster_const.parquet"),
        cache_parquet=Path("data/cache/enrichments/westminster_const_subdivided.parquet"),
        code_column="Census_Code",
        name_column="Name",
        layer="westminster_const",
    )
    report = check_upstream.check_all_upstream(
        _sample_manifest(), source_enrichments, _sample_snapshots(), fetch_json=fetcher
    )
    assert report.has_changes is True
    assert report.changed_domains == ["westminster_const"]
    probe = next(p for p in report.probes if p.target == "westminster_const")
    assert probe.changed is True
    assert probe.status == "config_changed"
    assert "source" in probe.detail
    assert "custom_constituencies.gpkg" in probe.detail

    # Missing recorded sources in snapshot index also flags config_changed.
    missing_sources_snaps = _sample_snapshots()
    missing_sources_snaps["domains"]["country"].pop("sources")
    report = check_upstream.check_all_upstream(
        _sample_manifest(), _sample_enrichments(), missing_sources_snaps, fetch_json=fetcher
    )
    assert report.has_changes is True
    assert report.changed_domains == ["country"]
    probe = next(p for p in report.probes if p.target == "country")
    assert probe.changed is True
    assert probe.status == "config_changed"
    assert "sources" in probe.detail

    # Removing a recorded where filter also flags config_changed.
    removed_where_snaps = _sample_snapshots()
    removed_where_snaps["domains"]["country"]["sources"][0]["where"] = "lower(Name) = 'england'"
    report = check_upstream.check_all_upstream(
        _sample_manifest(), _sample_enrichments(), removed_where_snaps, fetch_json=fetcher
    )
    assert report.has_changes is True
    assert report.changed_domains == ["country"]
    probe = next(p for p in report.probes if p.target == "country")
    assert probe.changed is True
    assert probe.status == "config_changed"
    assert "where" in probe.detail


def test_checked_in_gpkg_domains_match_checked_in_snapshot_index():
    store = boundary_snapshots.BoundarySnapshotStore()
    gpkg_enrichments = [e for e in store.load_enrichments() if e.source_type == "gpkg"]
    assert gpkg_enrichments
    snapshot_index = store.load_index()
    old_ms = _iso_to_ms("2026-12-01T00:00:00+00:00")
    responses = _baseline_responses(old_ms)
    counts = {fetch_boundaries.MARINE_SOURCES["scotland"]["query_url"]: 3}
    report = check_upstream.check_all_upstream(
        _sample_manifest(),
        gpkg_enrichments,
        snapshot_index,
        fetch_json=_make_fetcher(responses, counts),
    )
    assert report.changed_domains == []
    for enrichment in gpkg_enrichments:
        probe = next(p for p in report.probes if p.target == enrichment.domain)
        assert probe.changed is False
        assert probe.status == "unchanged"


def test_arcgis_newer_edit_date_and_count_drift_flags_only_matching_domain():
    old_ms = _iso_to_ms("2026-12-01T00:00:00+00:00")
    new_ms = _iso_to_ms("2026-12-16T12:00:00+00:00")
    responses = _baseline_responses(old_ms)
    responses["https://example.test/parks/FeatureServer/0?f=json"] = {
        "editingInfo": {"lastEditDate": new_ms}
    }
    counts = {
        fetch_boundaries.MARINE_SOURCES["scotland"]["query_url"]: 3,
        "https://example.test/itl1/FeatureServer/0/query": 11,
        "https://example.test/parks/FeatureServer/0/query": 16,
        "https://example.test/enl/FeatureServer/0/query": 34,
        "https://example.test/snsa/MapServer/3/query": 40,
    }
    report = check_upstream.check_all_upstream(
        _sample_manifest(),
        _sample_enrichments(),
        _sample_snapshots(),
        fetch_json=_make_fetcher(responses, counts),
    )
    assert report.has_changes is True
    assert report.boundaries_changed is False
    assert report.changed_domains == ["national_park"]


def test_arcgis_missing_editing_info_flags_only_that_domain():
    old_ms = _iso_to_ms("2026-12-01T00:00:00+00:00")
    responses = _baseline_responses(old_ms)
    responses["https://example.test/snsa/MapServer/3?f=json"] = {"name": "ProtectedSites"}
    counts = {
        fetch_boundaries.MARINE_SOURCES["scotland"]["query_url"]: 3,
        "https://example.test/itl1/FeatureServer/0/query": 11,
        "https://example.test/parks/FeatureServer/0/query": 15,
        "https://example.test/enl/FeatureServer/0/query": 34,
        "https://example.test/snsa/MapServer/3/query": 40,
    }
    report = check_upstream.check_all_upstream(
        _sample_manifest(),
        _sample_enrichments(),
        _sample_snapshots(),
        fetch_json=_make_fetcher(responses, counts),
    )
    assert report.has_changes is True
    assert report.boundaries_changed is False
    assert report.changed_domains == ["national_landscape"]
    nl_probe = next(p for p in report.probes if p.target == "national_landscape")
    assert nl_probe.status == "editingInfo_missing"


def test_vice_county_commit_pin_change_flags_vice_county():
    old_ms = _iso_to_ms("2026-12-01T00:00:00+00:00")
    responses = _baseline_responses(old_ms)
    counts = {
        fetch_boundaries.MARINE_SOURCES["scotland"]["query_url"]: 3,
        "https://example.test/itl1/FeatureServer/0/query": 11,
        "https://example.test/parks/FeatureServer/0/query": 15,
        "https://example.test/enl/FeatureServer/0/query": 34,
        "https://example.test/snsa/MapServer/3/query": 40,
    }
    enrichments = _sample_enrichments()
    snapshots = _sample_snapshots()
    snapshots["domains"]["vice_county"]["sources"][0]["source"] = (
        "https://raw.githubusercontent.com/org/repo/old_sha/vc.shp"
    )
    report = check_upstream.check_all_upstream(
        _sample_manifest(),
        enrichments,
        snapshots,
        fetch_json=_make_fetcher(responses, counts),
    )
    assert report.has_changes is True
    assert report.changed_domains == ["vice_county"]


def test_force_flags_all_without_http_calls():
    def _never_called(url: str) -> Any:
        raise AssertionError(f"Should not fetch when --force is set: {url}")

    enrichments = _sample_enrichments()
    report = check_upstream.check_all_upstream(
        _sample_manifest(),
        enrichments,
        _sample_snapshots(),
        force=True,
        fetch_json=_never_called,
    )
    assert report.forced is True
    assert report.has_changes is True
    assert report.boundaries_changed is True
    assert report.changed_domains == [e.domain for e in enrichments]


def test_partial_probe_error_records_error_and_continues():
    old_ms = _iso_to_ms("2026-12-01T00:00:00+00:00")
    responses = _baseline_responses(old_ms)
    responses["https://example.test/itl1/FeatureServer/0?f=json"] = RuntimeError("HTTP 503")
    counts = {
        fetch_boundaries.MARINE_SOURCES["scotland"]["query_url"]: 3,
        "https://example.test/itl1/FeatureServer/0/query": 11,
        "https://example.test/parks/FeatureServer/0/query": 15,
        "https://example.test/enl/FeatureServer/0/query": 34,
        "https://example.test/snsa/MapServer/3/query": 40,
    }
    report = check_upstream.check_all_upstream(
        _sample_manifest(),
        _sample_enrichments(),
        _sample_snapshots(),
        fetch_json=_make_fetcher(responses, counts),
    )
    assert report.has_changes is False
    assert len(report.probe_errors) == 1
    assert report.probe_errors[0]["target"] == "itl1"
    assert "HTTP 503" in report.probe_errors[0]["error"]


def test_cli_main_writes_json_out(tmp_path: Path, monkeypatch):
    old_ms = _iso_to_ms("2026-12-01T00:00:00+00:00")
    responses = _baseline_responses(old_ms)
    counts = {
        fetch_boundaries.MARINE_SOURCES["scotland"]["query_url"]: 3,
        "https://example.test/itl1/FeatureServer/0/query": 11,
        "https://example.test/parks/FeatureServer/0/query": 15,
        "https://example.test/enl/FeatureServer/0/query": 34,
        "https://example.test/snsa/MapServer/3/query": 40,
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(_sample_manifest()))
    snapshots_path = tmp_path / "enrichment_snapshots.json"
    snapshots_path.write_text(json.dumps(_sample_snapshots()))
    toml_path = tmp_path / "enrichments.toml"
    toml_path.write_text("[[enrichments]]\n")
    json_out = tmp_path / "probe.json"

    monkeypatch.setattr(
        boundary_snapshots.BoundarySnapshotStore,
        "load_enrichments",
        lambda self, path=None: _sample_enrichments(),
    )
    monkeypatch.setattr(check_upstream, "default_fetch_json", _make_fetcher(responses, counts))

    rc = check_upstream.main(
        [
            "--manifest",
            str(manifest_path),
            "--registry",
            str(toml_path),
            "--snapshots-index",
            str(snapshots_path),
            "--json-out",
            str(json_out),
        ]
    )
    assert rc == 0
    payload = json.loads(json_out.read_text())
    assert payload["has_changes"] is False
    assert payload["changed_domains"] == []
    assert datetime.fromisoformat(payload["checked_at"]).tzinfo == timezone.utc

    forced_out = tmp_path / "forced.json"
    rc_force = check_upstream.main(
        [
            "--force",
            "--manifest",
            str(manifest_path),
            "--registry",
            str(toml_path),
            "--snapshots-index",
            str(snapshots_path),
            "--json-out",
            str(forced_out),
        ]
    )
    assert rc_force == 0
    forced_payload = json.loads(forced_out.read_text())
    assert forced_payload["forced"] is True
    assert forced_payload["boundaries_changed"] is True
    assert forced_payload["changed_domains"] == [e.domain for e in _sample_enrichments()]
