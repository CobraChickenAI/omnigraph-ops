---
name: verify-omnigraph-build
description: Run fail-closed GraphPolicy queries, constant-RAM streaming vector/quote/schema verification, R8 idempotency snapshot drift checks, and synthetic negative gate tests before merging an Omnigraph branch to main. Use after loading data onto a review branch or when auditing an existing graph.
---

# Verify Omnigraph Build

Prove every structural, vector, verbatim-quote, hygiene, and `GraphPolicy` invariant passes on the review branch before merging to `main`.

## Steps

1. **Run streaming verification + live `GraphPolicy` checks:**
   - Invoke [verify_stream.py](../../scripts/verify_stream.py) against the review branch (never passes `--as` on direct targets; streams `omnigraph export` via `Popen` and discards vectors after dim/finite/L2-norm checks):
     ```bash
     uv run ../../scripts/verify_stream.py \
       --schema schema.pg \
       --target <target> \
       --graph <graph_id> \
       --branch ingest/<batch_id> \
       --governance-gq queries/governance.gq \
       --default-hygiene \
       --quote-rule "Assertion.quote:ExtractedFrom->Section.text" \
       --snapshot-out .derived/runs/<batch_id>/snapshot.json \
       --json-out .derived/runs/<batch_id>/verify_report.json
     ```
   - Confirm `status == "PASS"` and exit code `0` (`exit 4` indicates policy, vector, quote, schema, or drift failures).

2. **Preview branch diff & merge dry-run:**
   ```bash
   omnigraph query -e 'branch diff ingest/<batch_id> into main' --target <target> --graph <graph_id> --json
   omnigraph query -e 'branch merge ingest/<batch_id> into main dry run' --target <target> --graph <graph_id> --json
   ```
   - Watch for the engine's fixed `32 MiB` retained validation-key limit on `branch merge`; if hit, stage intermediate merges per [omnigraph-sharp-edges.md](../../references/omnigraph-sharp-edges.md).

3. **Run R8 idempotency check (on reruns):**
   - Pass `--prev-snapshot-json <prior_snapshot.json>` to `verify_stream.py` against an unchanged source snapshot to prove `node_counts`, `edge_counts`, and `slugs_by_type` show zero drift.

4. **Prove your gates can fail (synthetic negative tests):**
   - Adapt [test_gates_template.py](../../resources/tests/test_gates_template.py) to test your domain's `GraphPolicy` (including `public_content_incomplete_metadata()` from [governance_template.gq](../../resources/queries/governance_template.gq)) and hygiene/schema gates with positive control + R8 rerun + per-rule negative mutations asserting `returncode != 0`.

5. **Admin merge handoff:**
   - Present the verification report summary and the exact human admin merge command:
     ```bash
     omnigraph mutate -e 'branch merge ingest/<batch_id> into main' --target <admin_target> --graph <graph_id> --json
     omnigraph branch delete ingest/<batch_id> --target <admin_target> --graph <graph_id>
     ```
   - For direct local clusters, run `omnigraph index build --branch main --target <cluster_dir> --graph <graph_id>` while the server is stopped (with `--claim` on `0.17.2+`).
