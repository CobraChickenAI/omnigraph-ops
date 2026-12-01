# Omnigraph Ops — Always-On Guardrails & Router

## Non-Negotiable Invariants
- **Branches are for data; `main` is protected:** Never load or mutate bulk pipeline data directly onto `main` when a Cedar policy or review workflow is active. Fork an unprotected review branch (`--from main --branch ingest/<batch_id>`), verify fail-closed, then hand the `branch merge` command to an admin.
- **One source of truth (`schema.pg`):** Never hardcode node fields, edge endpoints, `@card` bounds, vector dimensions, or `@key` tuples in pipeline code. Every script derives them directly from `schema.pg`.
- **Mandatory cost pre-flight before scaling LLMs:** Never run full-corpus LLM extraction or deduplication without projecting pilot/stage token usage (`input`, `output`, `thought`, prompt overhead, Stage 3 dedupe) through `estimate_cost.py` first. Route bulk passes through Flash/Flash-Lite or `service_tier="flex"`; `--batch-api` fails closed (`exit 2`) until asynchronous Batch transport is implemented.
- **Verify fail-closed before merging:** Every ingestion branch must pass `GraphPolicy` queries (including `public_content_incomplete_metadata` when publishing) and constant-RAM streaming verification (`verify_stream.py`) before merge. Checks must exit nonzero on violation.
- **Never steal a live cluster admission lock:** Inspect `omnigraph cluster status --target <dir> --json` before direct cluster writes. Only clear a lock (`--force-unlock-stale`) after confirming the server and all prior writers stopped and I/O settled.
- **Check binary version alignment:** Run `omnigraph version` (and `omnigraph-server --version` on `0.17+`). If the installed CLI is newer than `0.17.1`, consult `omnigraph skill show` for engine behavior deltas.

## If You Are About To… -> Do This
| Task | Skill / Tool |
| :--- | :--- |
| Stand up `cluster.yaml`, Cedar branch-only auth, loopback HTTPS TLS, or source manifest checks | [scaffold-omnigraph-cluster](../skills/scaffold-omnigraph-cluster/SKILL.md) + [preflight.py](../scripts/preflight.py) |
| Run schema-driven extraction, sharded parallel embeddings, wave deduplication, citation screening, or `@card`-safe batch loading | [run-omnigraph-ingest](../skills/run-omnigraph-ingest/SKILL.md) |
| Run streaming vector/quote/schema verification, `GraphPolicy` checks, R8 idempotency snapshots, or negative gate tests | [verify-omnigraph-build](../skills/verify-omnigraph-build/SKILL.md) + [verify_stream.py](../scripts/verify_stream.py) |
| Debug an unexpected Omnigraph CLI, schema, BM25, or merge error | [omnigraph-sharp-edges.md](../references/omnigraph-sharp-edges.md) |

## Engine Traps to Never Repeat (`0.16.0`–`0.17.x`)
- `graph_id` must match `^[a-zA-Z0-9-]{1,64}$` (hyphens only; underscores fail).
- `cluster validate/plan/apply --config <dir>` takes the **directory** containing `cluster.yaml`, never the file path; `--target` selects the destination. Never pass `--writers-stopped` alongside `--config` (`exit 64`).
- Never pass `--as` to `omnigraph query` or `omnigraph export` on direct targets (`query does not accept --as` fails at runtime even though `--help` lists it).
- `provider: token` targets require `https://` in `0.17.1+` (`local_tls_gateway.py` + `transport.tls.ca.file` for local servers); `omnigraph access --json` `protocol: 2` uses `actor_id` and `actions | graph_wide`.
- BM25 indexes alphanumeric compounds like `code101` as one fused token.
- `omnigraph load` always requires `--mode merge|append|overwrite` and caps batches at `8,192` entities and `32 MiB` Arrow memory; `branch merge` caps retained validation keys at `32 MiB`.
- `DateTime` requires millisecond precision (`.123Z` or `.123000Z`; 6-digit `.123456` fails).
- The CLI sends bearer tokens only over HTTPS (`local_tls_gateway.py` terminates TLS for local authenticated servers).

## Mandatory Pre-Merge Verification Commands
```bash
uv run scripts/preflight.py --repo-root . --require-auth --target <pipeline_target> --graph <graph_id>
uv run scripts/verify_stream.py --schema schema.pg --target <target> --graph <graph_id> --branch <review_branch> --governance-gq queries/governance.gq
```
