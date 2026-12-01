# Cost Pre-Flight & Tier-Aware Rate Limiting

## Why Pilot Projection Is Mandatory
On large corpora (`8,000+` sections), flagship reasoning models bill **`thought_tokens` at the output token rate**. Without projecting pilot usage plus Stage 3 dedupe adjudication first, bulk extraction or pairwise passes can cross Tier-1 spend-rate caps (`$10 / 10 min`) and misbudget by >2x.

## Date-Aware Pricing & Multi-Stage Formula (`estimate_cost.py`)
Published Standard Paid Tier USD per 1M tokens (thinking tokens bill at `output_per_1m`):
- `gemini-3.8-flash`: **`$0.75 / $3.75`** introductory rate through **`2026-12-31`**, then **`$1.50 / $7.50`** starting `2027-01-01`.
- `gemini-3.5-flash-lite`: **`$0.30 / $2.50`**.
- `gemini-4-hydrogen`: **`$1.50 / $7.50`** (`gemini-4-argon`: `$2.00 / $10.00`).

`estimate_cost.py` supports both single-stage `--pilot-metrics` projection (`--cached-items` credits warm caches) and full multi-stage `cost_estimate.json` reports via split model routing (`--l2-model`, `--rel-model`, `--l3-model`, `--l3-dedupe-model`, `--dedupe-min-cosine`), explicitly adding prompt/schema overhead, thinking tokens, and Stage 3 dedupe adjudication.

## Cost-Control Levers & Fail-Closed `--batch-api` Guard
- **Split model routing:** Route high-volume Stage 3 dedupe adjudication to `gemini-3.5-flash-lite` while keeping extraction/synthesis on `gemini-3.8-flash` or `gemini-4-hydrogen`.
- **Flex inference (`--service-tier flex`):** Priced at **50% of Standard API** on the Interactions API, synchronous HTTP, sheddable under load with `503` (handled automatically by `RateLimitGate`).
- **`--batch-api` fails closed:** Until real asynchronous Batch API transport is wired end to end, `--batch-api` exits `2` (`NotImplementedError`) instead of applying an unverified `0.5x` discount.
- **Warm-cache crediting:** Pass `--cached-items` (or `--l2-cached` / `--rel-cached` / `--l3-cached` / `--l3-dedupe-cached`) so incremental reruns project true marginal USD cost.

## Coordinated `RateLimitGate` (`rate_limit.py`)
Independent worker threads hitting `429` or `503` share one thread-safe cooldown window (`wait_turn()` / `record_throttle()`), parsing HTTP `Retry-After` headers and `"retry in Xs"` body hints with separate Tier-1 spend-rate (`25s`), quota (`6s`), and Flex `503` (`5s`) backoffs.
