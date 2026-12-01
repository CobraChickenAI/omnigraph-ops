# Main-Anchored Wave Deduplication & Entity Resolution

## Incremental Convergence (`wave_dedupe.py`)
1. **Seed from `main`:** Pass `--main-export main_export.jsonl` (`omnigraph export --target ... --branch main`, never `--as` on direct targets).
2. **Deterministic static folding first:** Apply `--aliases` (`canonical_slug`, `aliases`, `forbidden_duplicate_slugs`) and `--resolutions` before calling any LLM.
3. **Hybrid Cosine + Token-Jaccard RRF:** Candidates above `--cos-threshold` / `--dedupe-min-cosine` (`0.70`) or `--jacc-threshold` (`0.35`) are scored via exact dot-product cosine + token Jaccard RRF (`1 / (60 + rank)`).
4. **Position-independent Stage 3 per-item cache:** Items cache under `item_<sha16>.json` keyed by `(model, system_inst, type, proposed_slug, proposed_text, sorted(candidate_slug, cosine))` without `item_id` or `doc_pos`. Legacy `adj_<batch_sha>.json` batch caches are read first and hydrated into `item_*.json` on hit so removing or editing one document never busts downstream batches.
5. **Batched 3-pass intra-wave Union-Find:** Never makes 1-item serial intra-wave calls; collects all intra-wave hits (Pass 1), adjudicates in parallel 20-item batches (Pass 2), and commits via Union-Find root compression (Pass 3).
6. **High-precision `review_queue.json`:** Defaults to `max_cos >= 0.90` on **`create_new` actions only** (never dumping already-merged `reuse` or already-linked `create_and_relate` rows, which go to `dedupe_log.json`), and suppresses obvious distinct siblings (version/volume differences `v1`/`v2`/`vol-1`/`vol-2`, document format variants like `plain-language`/`transcript`/`dossier`/`spec`, and opposing architectural pairs like `scale-up`/`scale-out`).

## Stage 2 Incremental Embedding Reuse (`embed_parallel.py`)
Pass `--prior-embeddings <prior_emb.jsonl>` to match unchanged `(type, slug, sha256(source_text))` vectors before sharding so deleting one document never shifts 250-row shard boundaries and re-embeds the corpus.

## Fast Pairwise Similarity & Truthful Citation Audits (`screen_citations.py`)
- `pairwise.pairwise_cosine_candidates()` uses an optional batched `numpy` float32 matmul prefilter (`uv sync --extra fast`) with exact float64 dot-product threshold verification (`~60s` vs ~67m pure-Python over 25k×25k nodes).
- `screen_citations.py` lexically screens claims against normalized whole-phrase external reference profiles, batch-verifies candidates (`cite_<hash>.json`), and emits truthful `pairs_evaluated`, `candidates_screened`, `cached_hits`, `uncached_verified`, and `found` counts in `relation_audit.json`.
