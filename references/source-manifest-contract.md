# Decoupled Source Manifest & Coverage Contract

Keeping source connectors decoupled behind one strict manifest contract lets you swap OAuth apps, local exports, S3 drops, or webhook collectors without rewriting Layers 1–3.

## `manifest.jsonl` Row Contract (Validated by `manifest_check.py`)
Every accepted or updated source record emits one JSON line containing:
- `slug` (deterministic kebab-case key without upstream URLs/tokens)
- `title` (human-readable clean title)
- `source_system` (declared upstream connector name)
- `source_native_id` (opaque immutable upstream ID)
- `content_sha256` (hex SHA-256 of raw bytes on disk)
- `archive_path` (repo-relative path under gitignored/archived source storage)
- `ingest_batch_id` (batch identifier)
- `ingest_date` (`YYYY-MM-DD`)
- `original_date_source` (e.g. `drive_modified`, `email_date_header`, `git_commit`, `export_pack`, `unknown`)
- `original_date` (`YYYY-MM-DD`) **or** `original_date_unknown_reason`
- `resolution` in `{"new", "updated", "hash_alias", "already_present"}`

## Real-Date & Hash-Alias Invariants
- Never copy `ingest_date` into `date_last_active` when `original_date != ingest_date` (unless `original_date_source == "export_pack"`).
- `manifest_check.py` fails closed if a single calendar day accounts for `> 10%` of non-`export_pack` `date_last_active` dates across `>= 20` records.
- `classify_against_catalog()` compares `(source_system, source_native_id)` and `content_sha256` against `main` so re-exported/moved files collapse onto `hash_alias` instead of duplicating nodes.

## `coverage.json` Contract
Every run must account for every enabled source declared in `sources_config`:
- Required non-negative integers: `seen`, `accepted`, `rejected`, `already_present`, `failed`.
- Invariants:
  - `seen == accepted + rejected + already_present + failed`
  - `failed == 0`
  - `(accepted + already_present) > 0` unless an explicit non-empty `zero_reason` is logged.

## Third-Party Inbox Protection & Public Metadata Gate
- **Normalized stem & copyright header detection (`manifest_check.py`):** Pass `--third-party-overrides overrides.json` (`reclassify_third_party_ref` paths + `reclassify_third_party_ref_stems`) and run `detect_third_party_copyright_header()` (`© 20xx ... All rights reserved`) + `classify_against_catalog(...)` during connector pulls so third-party books dropped into an inbox folder classify as `already_present` (linking to the canonical `third_party_ref` slug) instead of leaking as first-party claims or public `ContentUnit`s.
- **Public metadata policy gate:** Populate `content_kind`, `audience`, `pillar`, and `tags` on every `public_candidate`/`published` `ContentUnit` and enforce completeness with the error-severity `public_content_incomplete_metadata()` query in [governance_template.gq](../resources/queries/governance_template.gq).
