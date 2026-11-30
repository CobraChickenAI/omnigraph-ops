# Omnigraph Ops (`omnigraph-ops`)

Domain-agnostic Antigravity agent plugin and `uv`-managed Python `>=3.11` toolkit providing the operational plumbing around the **Omnigraph** (`0.16.0`–`0.17.x`) graph engine.

Every script reads `schema.pg` directly as its single source of truth — zero hardcoded domain schemas, zero personal assumptions, and fail-closed nonzero exit codes on every gate.

## What It Solves

| Capability | Module / Script | What It Enforces |
| :--- | :--- | :--- |
| **Schema IR Compiler** | [schema_ir.py](src/omnigraph_ops/schema_ir.py) | Parses `.pg` nodes, interfaces, edge `@card`/`@key`, `@embed`, `@range`, `@check`, inline enums; compiles JSON Schemas and `embed` specs |
| **Stage 0 Preflight** | [preflight.py](scripts/preflight.py) | CLI/server version check, `.gitignore` isolation, `graph_id` hyphen rule, `omnigraph lint`, `cluster validate`, Cedar `main`-write protection |
| **Cost Gate & Cooldowns** | [estimate_cost.py](scripts/estimate_cost.py) + [rate_limit.py](src/omnigraph_ops/rate_limit.py) | Pilot-to-corpus USD/token projection (including output-billed thinking tokens), Flash/Flex/Batch routing, thread-safe `RateLimitGate` |
| **Schema-Driven Extraction** | [extract_from_schema.py](scripts/extract_from_schema.py) | Extracts structured nodes directly from any `.pg` node type with content-hash caching, verbatim quote verification, and `--mock-llm` CI mode |
| **Sharded Parallel Embed** | [embed_parallel.py](scripts/embed_parallel.py) | Accelerates `omnigraph embed` with verified `.meta.json` shard caching, `Retry-After` backoff, dimension/finite/L2-norm checks |
| **Main-Anchored Dedupe** | [wave_dedupe.py](scripts/wave_dedupe.py) | Cosine + Jaccard RRF candidate search, batched 3-pass Union-Find intra-wave resolution, compound `@key` edge dedupe, monotonic updates |
| **`@card`-Safe Batch Loader** | [load_batches.py](scripts/load_batches.py) | Packs `<8,192` entities & `<32 MiB` Arrow batches, co-locates `@card(1..)` edges by `(type, slug)`, inspects/recovers cluster locks safely |
| **Streaming Verifier** | [verify_stream.py](scripts/verify_stream.py) | Constant-RAM `Popen` export scan (vectors, schema rules, hygiene, verbatim quotes), dynamic `GraphPolicy` execution, R8 snapshot drift checks |
| **Manifest & Local TLS** | [manifest_check.py](scripts/manifest_check.py) + [local_tls_gateway.py](scripts/local_tls_gateway.py) | Swappable connector manifest/coverage contract + loopback HTTPS TLS relay for bearer-authenticated local clusters |

## Quick Start (`uv`)

```bash
git clone https://github.com/CobraChickenAI/omnigraph-ops.git
cd omnigraph-ops
uv sync --dev
uv run omnigraph-ops --help
uv run omnigraph-ops schema-inspect --schema path/to/schema.pg
```

All core scripts under `scripts/` also include PEP 723 inline headers with zero third-party runtime dependencies, so they run standalone via `uv run scripts/<name>.py` or directly on Python `3.11+`.

## Antigravity Plugin Structure

- [plugin.json](plugin.json) — Antigravity plugin manifest
- [rules/AGENTS.md](rules/AGENTS.md) — lean always-on guardrails, router, and engine sharp edges
- `skills/` — progressive-disclosure skills:
  - [scaffold-omnigraph-cluster](skills/scaffold-omnigraph-cluster/SKILL.md)
  - [run-omnigraph-ingest](skills/run-omnigraph-ingest/SKILL.md)
  - [verify-omnigraph-build](skills/verify-omnigraph-build/SKILL.md)
- `references/` — deep dives loaded on demand ([omnigraph-sharp-edges.md](references/omnigraph-sharp-edges.md), [cedar-branch-workflow.md](references/cedar-branch-workflow.md), [cost-and-rate-limits.md](references/cost-and-rate-limits.md), [source-manifest-contract.md](references/source-manifest-contract.md), [entity-resolution.md](references/entity-resolution.md))
- `resources/` — copyable Cedar policy, `cluster.yaml`, `.gq` governance, and synthetic gate-test templates

## Qualification & Checks

```bash
uv run ruff check .
uv run mypy src tests scripts
uv run pytest -v
uv run scripts/validate_plugin.py
```

The test suite includes unit tests, synthetic negative-gate tests, and live qualification against real `omnigraph` + `omnigraph-server` + loopback HTTPS TLS + Cedar policy refusals on ephemeral temp ports.

## License

Licensed under the [MIT License](LICENSE).
