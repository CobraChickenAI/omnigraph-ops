# Cost Pre-Flight & Tier-Aware Rate Limiting

## Why Pilot Projection Is Mandatory
On large corpora (`8,000+` sections), flagship reasoning models bill **`thought_tokens` at the output token rate**. Without projecting pilot usage first, bulk extraction or pairwise relation passes can silently cross Tier-1 spend-rate caps (`$10 / 10 min`) and trigger hundreds of cooldown pauses.

## Cost Projection Formula (`estimate_cost.py`)
Given pilot usage `(input_tokens, output_tokens, thought_tokens)` over `pilot_items` and target `corpus_items`:
1. `scale = corpus_items / pilot_items`
2. `projected_usd = tier_multiplier * ((P_in / 1e6 * rate_in) + ((P_out + P_out_thought) / 1e6 * rate_out))`
3. `tier1_min_minutes = (projected_usd / 10.0) * 10.0` (lower bound under Tier 1 `$10 / 10 min` ceiling)

## Cost-Control Levers
- **Model tiering:** Prefer Flash (`gemini-3.8-flash`: `$0.75/1M` in, `$3.75/1M` out) or Flash-Lite (`gemini-3.5-flash-lite`: `$0.30/1M` in, `$2.50/1M` out) for bulk structured extraction; reserve Pro-band models (`gemini-4-argon` `$2.00/$10.00` or `gemini-4-hydrogen`) for small high-judgment steps.
- **Flex inference (`--service-tier flex`):** Priced at **50% of Standard API** on the Interactions API, synchronous HTTP, sheddable under load with `503` (handled automatically by `RateLimitGate`).
- **Batch API:** **50% off Standard API** for asynchronous bulk runs where wall-clock latency is flexible.
- **Thinking budget:** Set `thinking_level="low"` or `"minimal"` for schema-constrained extraction so `thought_tokens` stay small.

## Coordinated `RateLimitGate` (`rate_limit.py`)
Independent worker threads hitting `429` or `503` must share a single thread-safe cooldown window (`wait_turn()` / `record_throttle()`):
- Parses HTTP `Retry-After` headers and `"retry in Xs"` body hints.
- Separates Tier-1 spend-rate `429`s (`spend_base_s=25s`) from short quota `429`s (`6s`) and Flex `503`s (`5s`).
- Supports `--min-interval` dispatch spacing across concurrent workers.
