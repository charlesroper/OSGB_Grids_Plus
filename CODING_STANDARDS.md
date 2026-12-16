# Coding Standards — OSGB Grids Plus

Judgement-call standards for `/code-review`. Mechanical rules (`ruff check`, `ruff format`, banned GDAL calls, mandatory DuckDB pragmas, PEP 723 headers) are enforced deterministically by `pytest` and `.github/workflows/ci.yml`.

## SQL & Geospatial Code
- **No string-mutating SQL templates:** Pass macro or column names cleanly and interpolate `{macro}(x, y)` rather than mutating SQL strings with `.replace('x', ...)`.
- **Self-contained SQL macros:** Every BNG coordinate macro (`bng_100km`..`bng_1km`) must map *any* `(x, y)` coordinate inside a tile to that tile's reference via integer floor division — never rely implicitly on caller step alignment.
- **No dead columns in CTEs:** Drop diagnostic columns (e.g. `zone`) from intermediate SQL tables if no downstream query reads them.

## Python CLI Scripts
- **Lean PEP 723 headers:** Declare only external PyPI packages actually imported or invoked by that script (sibling repo-root imports are permitted and resolved by `ty` via `pyproject.toml`); keep standalone CLI scripts runnable via `uv run <script>.py` from repo root.
- **Deduplicate shared I/O and ingestion helpers:** Share one helper across branches for repeated patterns (e.g. `force` vs cached staging, single-request vs ObjectID-chunked FeatureServer fetches, atomic temp-file Parquet writes, or SHA-256 verification assertions).
- **Test new CLI flags:** When adding or modifying `argparse` options, add a unit test exercising `main()` with those flags.
- **Resource cleanup:** Close SQLite and DuckDB connections deterministically (`contextlib.closing` or context managers) so verification runs with zero `ResourceWarning`s.
- **Explicit shortcuts:** Any deliberate shortcut with a known limit carries a one-line comment: `shortcut: <the limit>, <when to upgrade>`.
