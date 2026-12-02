<div align="center">

<img src="assets/logo.svg" alt="Omnigraph Ops logo" width="72" height="72" />

# Omnigraph Ops

**Fail-closed ingestion, cost-gated LLM extraction, wave deduplication, Cedar branch guardrails, and streaming verification for [ModernRelay Omnigraph](https://github.com/ModernRelay/omnigraph) (`0.16.0`–`0.17.x`).**

[![CI](https://img.shields.io/github/actions/workflow/status/CobraChickenAI/omnigraph-ops/ci.yml?branch=main&style=flat-square&label=CI)](https://github.com/CobraChickenAI/omnigraph-ops/actions/workflows/ci.yml)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-3776ab?style=flat-square)](pyproject.toml)
[![Zero Core Deps](https://img.shields.io/badge/core%20deps-0-10b981?style=flat-square)](pyproject.toml)
[![MIT License](https://img.shields.io/badge/license-MIT-5a6580?style=flat-square)](LICENSE)

[Why This Exists](#why-this-exists) · [Pipeline](#end-to-end-pipeline) · [Cedar Guardrails](#branch-safety--cedar-guardrails) · [Quick Start](#quick-start) · [Antigravity Plugin](#antigravity-plugin) · [Sharp Edges](#omnigraph-sharp-edges-field-guide)

</div>

---

Every script in `omnigraph-ops` reads your `.pg` schema directly as its single source of truth—no hardcoded domain types, no core runtime dependencies outside Python `3.11+` stdlib, and nonzero exit codes on every gate. Ships both as a standalone `uv` CLI toolkit and as an [Antigravity](https://github.com/CobraChickenAI/omnigraph-ops) agent plugin.

## Why This Exists

Scaling Omnigraph beyond a small notebook runs into sharp operational walls:

- **Batch & cardinality ceilings:** `omnigraph load` caps atomic batches at `8,192` entities and `32 MiB` Arrow memory, and requires outgoing `@card(1..)` edges to land in the same batch as their source nodes.
- **Runaway LLM & embedding spend:** Running full-corpus extraction or deduplication without projecting pilot token counts—including thinking tokens and prompt overhead—burns budget before the first merge.
- **Unprotected `main` writes & TLS rules:** Automated pipelines should write to review branches (`ingest/<batch_id>`), never `main`, and `omnigraph` `0.17.1+` refuses `http://` endpoints on bearer-token targets.
- **Cross-wave entity drift:** Re-ingesting incremental document waves creates duplicate nodes and `@key` edge collisions unless deduplication anchors against existing `main` state.
- **Memory spikes on validation:** Loading full graph exports into memory for post-ingest QA breaks on larger graphs unless verification streams row by row.

## End-to-End Pipeline

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/diagrams/pipeline-overview-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="assets/diagrams/pipeline-overview-light.png">
    <img src="assets/diagrams/pipeline-overview-light.png" alt="Omnigraph Ops pipeline architecture from schema.pg through preflight, extraction, embedding, batch load, and streaming verification" width="900">
  </picture>
</p>

<p align="center">
  <sub>Interactive HTML sources: <a href="docs/diagrams/pipeline-overview.html">light</a> · <a href="docs/diagrams/pipeline-overview-dark.html">dark</a></sub>
</p>

| Stage | Module / Script | What It Enforces |
| :--- | :--- | :--- |
| **Schema IR** | [schema_ir.py](src/omnigraph_ops/schema_ir.py) | Compiles `.pg` nodes, interfaces, `@card`, `@key`, `@embed`, `@range`, `@check`, and inline enums into JSON Schemas and embed specs |
| **Preflight & Manifest** | [preflight.py](scripts/preflight.py) · [manifest_check.py](scripts/manifest_check.py) | Verifies CLI/server versions, hyphenated `graph_id`, `.pg`/`.gq` lint, `cluster validate`, `https://` TLS + Cedar `main`-write protection, and source coverage |
| **Cost Gate & Extract** | [estimate_cost.py](scripts/estimate_cost.py) · [extract_from_schema.py](scripts/extract_from_schema.py) | Projects USD/tokens from pilot runs (including thinking tokens & warm-cache credits), enforces `--batch-api` safety, and extracts schema-valid nodes with verbatim quote checks |
| **Parallel Embed** | [embed_parallel.py](scripts/embed_parallel.py) · [rate_limit.py](src/omnigraph_ops/rate_limit.py) | Shards `omnigraph embed` with verified `.meta.json` caches, incremental `--prior-embeddings` reuse, `Retry-After` backoff, and L2/finite checks |
| **Dedupe & Citations** | [wave_dedupe.py](scripts/wave_dedupe.py) · [screen_citations.py](scripts/screen_citations.py) | Anchors incremental waves to `main` via batched Union-Find, emits high-precision review queues, and screens pairwise vectors (`numpy` + exact float64) |
| **`@card`-Safe Load** | [load_batches.py](scripts/load_batches.py) | Packs `<8,192` entities & `<32 MiB` Arrow batches, keeps backward `@card(1..)` edges atomic with their source nodes, and checks cluster admission locks safely |
| **Streaming Verify** | [verify_stream.py](scripts/verify_stream.py) | Scans exports in constant RAM (vectors, schema rules, hygiene, verbatim quotes), runs `.gq` `GraphPolicy` assertions, and checks idempotent rebuild snapshots |

## Branch Safety & Cedar Guardrails

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/diagrams/cedar-branch-guardrails-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="assets/diagrams/cedar-branch-guardrails-light.png">
    <img src="assets/diagrams/cedar-branch-guardrails-light.png" alt="Secure paved road showing HTTPS bearer auth through local TLS gateway and Cedar policy gate blocking direct main writes" width="900">
  </picture>
</p>

<p align="center">
  <sub>Interactive HTML sources: <a href="docs/diagrams/cedar-branch-guardrails.html">light</a> · <a href="docs/diagrams/cedar-branch-guardrails-dark.html">dark</a></sub>
</p>

- **Loopback HTTPS for local servers:** [local_tls_gateway.py](scripts/local_tls_gateway.py) terminates TLS (`https://127.0.0.1:8443/` → `http://127.0.0.1:8081/`) so `omnigraph` `0.17.1+` sends bearer tokens cleanly without relaxing CLI transport checks.
- **Cedar `main` protection:** Starter [graph.policy.yaml](resources/cedar/graph.policy.yaml) and [server.policy.yaml](resources/cedar/server.policy.yaml) restrict automated `pipelines` tokens to unprotected branches (`ingest/<batch_id>`).
- **Pre-flight proof:** [preflight.py](scripts/preflight.py) verifies `omnigraph access --json` (protocol 2 `actions | graph_wide`) actually refuses `main` writes for the pipeline actor before ingestion starts.

## Quick Start

### Zero-Clone CLI (`uvx`)

```bash
uvx --from git+https://github.com/CobraChickenAI/omnigraph-ops@v0.1.0 omnigraph-ops --help
```

### Local Development Checkout (`uv`)

```bash
git clone https://github.com/CobraChickenAI/omnigraph-ops.git
cd omnigraph-ops
uv sync --dev
uv run omnigraph-ops schema-inspect --schema path/to/schema.pg
```

All core scripts under `scripts/` include PEP 723 inline headers with zero third-party runtime dependencies, so they run standalone via `uv run scripts/<name>.py` or directly on Python `3.11+`.

### Optional Extras

| Extra | Package | Unlocks | Install |
| :--- | :--- | :--- | :--- |
| `gemini` | `google-genai>=3.5.0` | Live Gemini extraction (`extract_from_schema.py` without `--mock-llm`) | `uv sync --extra gemini` |
| `fast` | `numpy>=1.26` | Batched float32 cosine matmul in `screen_citations.py` | `uv sync --extra fast` |
| `yaml` | `pyyaml>=6.0` | Richer YAML policy/config inspection | `uv sync --extra yaml` |
| `sdk` | `omnigraph>=0.16.0` | Python Omnigraph SDK bindings alongside the CLI bridge | `uv sync --extra sdk` |

### Verified `schema-inspect` Output

Given a `.pg` schema defining interfaces, `@embed`, `@key`, and `@card`:

```text
interface Searchable {
    search_text: String @index
    embedding: Vector(768)? @embed("search_text") @index
}

node SourceItem {
    slug: String @key
    title: String @index
}

node Claim implements Searchable {
    slug: String @key
    statement: String @index
}

edge DerivedFrom: Claim -> SourceItem @card(1..) {
    @key(@src, @dst)
}
```

Running `uv run omnigraph-ops schema-inspect --schema sample.pg` compiles the Schema IR directly:

```json
{
  "status": "PASS",
  "interfaces": [
    "Searchable"
  ],
  "node_count": 2,
  "edge_count": 1,
  "nodes": [
    "Claim",
    "SourceItem"
  ],
  "edges": {
    "DerivedFrom": [
      "Claim",
      "SourceItem",
      1,
      null
    ]
  },
  "vector_columns": {
    "Claim": [
      [
        "embedding",
        768
      ]
    ]
  }
}
```

## Antigravity Plugin

`omnigraph-ops` is packaged as a progressive-disclosure Antigravity plugin ([plugin.json](plugin.json)):

- [rules/AGENTS.md](rules/AGENTS.md) — lean always-on guardrails, skill router, and engine invariants
- `skills/` — focused workflows loaded on demand:
  - [scaffold-omnigraph-cluster](skills/scaffold-omnigraph-cluster/SKILL.md) — Cedar policies, `cluster.yaml`, TLS gateway, manifest checks, Stage 0 preflight
  - [run-omnigraph-ingest](skills/run-omnigraph-ingest/SKILL.md) — cost projection, schema-driven extraction, sharded embeddings, wave dedupe, batch load
  - [verify-omnigraph-build](skills/verify-omnigraph-build/SKILL.md) — streaming verification, `.gq` `GraphPolicy` assertions, negative gates
- `references/` — deep dives ([cedar-branch-workflow.md](references/cedar-branch-workflow.md), [cost-and-rate-limits.md](references/cost-and-rate-limits.md), [entity-resolution.md](references/entity-resolution.md), [source-manifest-contract.md](references/source-manifest-contract.md))
- `resources/` — copyable [cluster.template.yaml](resources/schemas/cluster.template.yaml), Cedar policies, [governance_template.gq](resources/queries/governance_template.gq), and [test_gates_template.py](resources/tests/test_gates_template.py)

Built-in starter prompts from `plugin.json`:

- *"Scaffold a Cedar branch-protected cluster.yaml and run preflight auth checks"*
- *"Project LLM extraction costs from a pilot and run schema-driven ingest onto a review branch"*
- *"Run streaming verification, GraphPolicy checks, and synthetic negative gate tests before merging to main"*

## Omnigraph Sharp Edges Field Guide

Even if you do not install the CLI, [references/omnigraph-sharp-edges.md](references/omnigraph-sharp-edges.md) documents a tested compatibility matrix (`0.16.0` → `0.17.1` → `0.17.2-edge`) and 11 concrete engine traps—including `cluster apply --config <dir>` directory semantics, `query --as` direct-target refusals, BM25 alphanumeric token fusion, `DateTime` fractional precision rules, and protocol-2 `access --json` fields.

## Qualification & Checks

```bash
uv run ruff check .
uv run mypy src tests scripts
uv run pytest -v
uv run scripts/validate_plugin.py
```

The test suite covers unit checks, synthetic negative-gate tests, and live qualification against real `omnigraph` + `omnigraph-server` + loopback HTTPS TLS + Cedar policy refusals on ephemeral temp ports.

## License

Licensed under the [MIT License](LICENSE).
