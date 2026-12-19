## Summary

<!-- Write short, plain sentences (STE-80) using canonical terms from GLOSSARY.md. -->

### What changed

-

### Why

-

## Related issue

Closes #

## Completion gates

- [ ] Gate 1: `uv run ruff check .`, `uv run ruff format --check .`, `uv run ty check`, and `uv run pytest` pass
- [ ] `uvx --from actionlint-py actionlint` passes if workflows changed
- [ ] Gate 2: `uv run verify_pipeline.py` passes if pipeline outputs or build scripts changed
- [ ] Gate 3: `manifest.json` is current if outputs changed
- [ ] Gate 4: `docs/FIELD_NOTES.md` entry added for epics, milestones, or meaningful output, schema, or performance changes
