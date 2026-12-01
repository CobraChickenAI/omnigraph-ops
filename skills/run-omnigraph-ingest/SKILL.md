---
name: run-omnigraph-ingest
description: Execute an end-to-end cost-gated, main-anchored Omnigraph ingestion pipeline: Stage 0 preflight, schema-compiled extraction, pilot-to-corpus USD cost gate, sharded parallel embedding, batched Union-Find wave deduplication, and @card-safe review-branch loading. Use when extracting, embedding, deduplicating, or bulk loading data into Omnigraph.
---

# Run Omnigraph Ingest

Run a repeatable, incremental, fail-closed Omnigraph ingestion pass onto an unprotected review branch (`ingest/<batch_id>`).

## Workflow

1. **Stage 0 — Pre-flight gate:**
   - Run [preflight.py](../../scripts/preflight.py) first (`--require-auth` when targeting a live server). Stop immediately on nonzero exit.

2. **Stage 1 — Validate source manifest & coverage (if pulling sources):**
   - Run [manifest_check.py](../../scripts/manifest_check.py) against `manifest.jsonl` and `coverage.json`.

3. **Stage 2 — Pilot extraction & mandatory cost projection:**
   - Run [extract_from_schema.py](../../scripts/extract_from_schema.py) on a stratified pilot slice (`10–25` spans) first to capture real `usage` (`input_tokens`, `output_tokens`, output-billed `thought_tokens`) in `metrics.json`.
   - Project full-corpus USD cost (date-aware Gemini pricing, thinking tokens, prompt/schema overhead, Stage 3 dedupe adjudication, and warm cache credits; `--batch-api` fails closed with exit `2`) using [estimate_cost.py](../../scripts/estimate_cost.py) before scaling (see [cost-and-rate-limits.md](../../references/cost-and-rate-limits.md)):
     ```bash
     uv run ../../scripts/estimate_cost.py \
       --l2-units 8000 --rel-pairs 2000 --l3-docs 400 \
       --l2-model gemini-3.8-flash --l3-dedupe-model gemini-3.5-flash-lite \
       --service-tier flex --max-usd 25.0 --out .derived/cost_estimate.json
     ```
   - Scale extraction with `--pilot-metrics`, `--pilot-items`, and `--max-usd` wired in so cost overruns fail closed.

4. **Stage 3 — Sharded parallel embeddings (with incremental reuse):**
   - Derive the embedding spec straight from `schema.pg` and run [embed_parallel.py](../../scripts/embed_parallel.py) (pass `--prior-embeddings` so single-doc edits reuse unchanged vectors instead of shifting 250-row shard boundaries):
     ```bash
     uv run ../../scripts/embed_parallel.py \
       --schema schema.pg \
       --types Concept,Thesis \
       --input candidates.jsonl \
       --output candidates_emb.jsonl \
       --prior-embeddings prior_candidates_emb.jsonl \
       --shard-size 250 \
       --workers 8
     ```

5. **Stage 4 — `main`-anchored batched wave deduplication & citation screening:**
   - Export current canonical nodes from `main` (`omnigraph export --target <target> --graph <graph_id> --branch main > main_export.jsonl`, never passing `--as` on direct targets).
   - Run [wave_dedupe.py](../../scripts/wave_dedupe.py) (position-independent `item_*.json` + legacy `adj_*.json` cache hydration, high-precision `review_queue.json` `>= 0.90` on `create_new` only with sibling suppression, `--dedupe-min-cosine`, compound `@key` edge dedupe; see [entity-resolution.md](../../references/entity-resolution.md)):
     ```bash
     uv run ../../scripts/wave_dedupe.py \
       --schema schema.pg \
       --nodes candidates_emb.jsonl \
       --edges candidate_edges.jsonl \
       --main-export main_export.jsonl \
       --out deduped/ \
       --cache .derived/dedupe_cache \
       --fail-on-ambiguous
     ```
   - If connecting external references, run [screen_citations.py](../../scripts/screen_citations.py) for truthful `relation_audit.json` counts (`pairs_evaluated`, `candidates_screened`, `found`).

6. **Stage 5 — Schema-driven `@card`-safe review-branch load:**
   - Load onto a forked review branch using [load_batches.py](../../scripts/load_batches.py) (keeps `<8,192` entities / `<32 MiB`, packs `@card(1..)` edges with source nodes, respects cluster locks):
     ```bash
     uv run ../../scripts/load_batches.py \
       --schema schema.pg \
       --nodes deduped/nodes.jsonl \
       --edges deduped/edges.jsonl \
       --target <pipeline_target> \
       --graph <graph_id> \
       --from main \
       --branch ingest/<batch_id> \
       --mode merge
     ```
   - Proceed to [verify-omnigraph-build](../verify-omnigraph-build/SKILL.md) before merging.
