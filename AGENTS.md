# AGENTS.md — OSGB Grids Plus

Greenfield British National Grid (`EPSG:27700`) dataset generator and geospatial pipeline built on DuckDB, Terrio, and GitHub Actions.

## Navigation Pointers
- **Domain vocabulary & canonical terms:** read `GLOSSARY.md`.
- **Schemas, DuckDB pragmas, CRS & spatial predicates:** read `docs/DATA_MODEL.md`.
- **Mechanical guardrails:** enforced by `tests/test_macros.py` (BNG macros, DuckDB pragmas, `#!/usr/bin/env -S uv run` without PEP 723 sandboxes, `# noqa shortcut:`, `Authorization:` error wrapping, offline `build_bridge.py` imports, and workflow `curl --retry`).
- **Architecture decisions (ADRs):** read `docs/adr/`.
- **DuckDB spatial gotchas, spatial joins, subdivision, SVG inspection, `curl` / GitHub Release uploads, or UK upstream URLs:** read `docs/RUNBOOK.md`.
- **Code review standards (judgement calls):** read `CODING_STANDARDS.md`.
- **Milestone engineering journal:** append telemetry-backed entries to `docs/FIELD_NOTES.md`.

## Scope & Licensing
- **Geography & Licence:** Great Britain (`england`, `wales`, `scotland`) in `EPSG:27700` across the **Great Britain 12NM Extent**. Pipeline code is `MIT`, compiled and derived datasets are `CC-BY-4.0`, and upstream boundary data retains its upstream licence (`OGL-UK-3.0` or `GPL-3.0-only`) declared per entry in `enrichments.toml` (see `README.md` and `NOTICE`).

## Testing Loop
- During TDD iterations, target individual tests with `uv run pytest -k <test>` (stays under 10s); run `uv run pytest` in full before completing a change.

## Issue Completion Gate
Every issue requires gate 1 (and all `- [ ]` tasks checked off on the GitHub issue before closing); epic completion or changes to `dist/` outputs, `build_grids.py`, `build_bridge.py`, or `verify_pipeline.py` require all four gates:
1. `uv run ruff check .`, `uv run ruff format --check .`, `uv run ty check`, and `uv run pytest` pass.
2. `uv run verify_pipeline.py` exits 0 with all parity, CRS, schema, and invariant checks green.
3. `manifest.json` reflects the exact inputs, outputs, versions, and SHA-256 hashes.
4. `docs/FIELD_NOTES.md` has the milestone's telemetry-backed entry appended (see the entry template at the top of `docs/FIELD_NOTES.md`).

## Agent skills

### Issue tracker

Issues and specs are tracked as GitHub Issues in `charlesroper/OSGB_Grids_Plus` via `gh`. See `docs/agents/issue-tracker.md`.

### Triage labels

Default canonical triage labels (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`). See `docs/agents/triage-labels.md`.

### Domain docs

Single-context layout (`GLOSSARY.md` and `docs/adr/` at the repo root). See `docs/agents/domain.md`.
