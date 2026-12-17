# Domain Docs

How the engineering skills should consume this repo's domain documentation when exploring the codebase.

## Before exploring, read these

- **`GLOSSARY.md`** at the repo root for canonical domain terms.
- **`docs/adr/`**: read ADRs that touch the area you're about to work in.

If either file is missing, **proceed silently**. Don't flag its absence; don't suggest creating it upfront.

## File structure

```
/
├── GLOSSARY.md
├── docs/adr/
│   ├── 0001-decoupled-boundary-snapshots.md
│   └── 0002-staged-sync-and-calver-releases.md
└── ...
```

## Use the glossary's vocabulary

When your output names a domain concept (in an issue title, a refactor proposal, a hypothesis, a test name), use the term as defined in `GLOSSARY.md`. Don't drift to synonyms the glossary explicitly avoids.

If the concept you need isn't in the glossary yet, that's a signal: either you're inventing language the project doesn't use (reconsider) or there's a real gap (note it for a later glossary update).

## Flag ADR conflicts

If your output contradicts an existing ADR, surface it explicitly rather than silently overriding:

> _Contradicts ADR-0001 (decoupled Boundary Snapshots), but worth reopening because…_
