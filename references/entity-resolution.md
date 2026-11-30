# Main-Anchored Wave Deduplication & Entity Resolution

## Why Wave Dedupe + Main Anchoring
Starting entity resolution from an empty dictionary causes incremental runs to mint duplicate slugs or shift wave boundaries. `wave_dedupe.py` keeps identity convergent across independent runs:

1. **Seed from `main`:** Pass `--main-export main_export.jsonl` (produced by `omnigraph export --target ... --branch main`). Existing canonical nodes, search text, and normalized vectors populate `canonical_pool` before any new candidate is evaluated.
2. **Deterministic static folding first:** Apply `--aliases` (`canonical_slug`, `aliases`, `forbidden_duplicate_slugs`) and `--resolutions` before calling any LLM. Minting a `forbidden_duplicate_slugs` entry fails closed.
3. **Hybrid Cosine + Token-Jaccard RRF:** Candidates above `--cos-threshold` (`0.70`) or `--jacc-threshold` (`0.35`) are scored via exact dot-product cosine + token Jaccard RRF (`1 / (60 + rank)`).
4. **Batched 3-Pass Intra-Wave Union-Find:**
   - Inter-wave candidates run in parallel batches (`--adjudicate-batch-size 20`).
   - Intra-wave resolution never makes 1-item serial calls:
     - **Pass 1:** Collect candidate hits against earlier items in the wave.
     - **Pass 2:** Adjudicate all intra-wave hits in parallel 20-item batches.
     - **Pass 3:** Commit deterministically via Union-Find root compression (`tent_to_final`).
5. **Monotonic updates & compound `@key` edge dedupe:**
   - Reused nodes widen `date_first_seen`/`date_last_active` and merge `aliases` rather than overwriting history.
   - Emitted edges deduplicate by exact `schema.pg` `@key(@src, @dst[, prop...])` tuples so multi-relation edges (`ConceptRelation` with `depends_on` vs `contrasts_with`) stay distinct without duplicating identical edges.
   - Unresolved high-similarity candidates (`max_cos >= 0.84`) land in `review_queue.json`; pass `--fail-on-ambiguous` to halt for human resolution.
