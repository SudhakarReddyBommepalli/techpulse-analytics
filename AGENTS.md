# Repository rules for coding agents

- Read `PROMPT.md` completely before changing behavior; it is the authoritative specification.
- Inspect source data and current code before editing. Preserve required schemas and business rules.
- Make focused changes and keep dependencies and infrastructure minimal.
- Run relevant tests when behavior changes; never claim tests or local pipeline execution that did not happen.
- Protect source datasets, credentials, local configuration and secrets from accidental publication.
- Update tests and documentation when behavior, assumptions or schemas change.

