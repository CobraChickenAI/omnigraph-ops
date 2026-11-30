# Omnigraph Ops — Contributor & Agent Router

`omnigraph-ops` is a publishable, domain-agnostic Antigravity plugin and `uv`-managed Python `>=3.11` package providing production Omnigraph operational plumbing.

## Core Invariants
- **Single source of truth:** All node/edge contracts, `@card`, `@key`, `@embed` dimensions, `@range`, and `@check` rules are parsed dynamically from `.pg` schemas in [schema_ir.py](src/omnigraph_ops/schema_ir.py). Never hardcode domain schemas or edge endpoint maps.
- **Zero personal or domain assumptions:** Never commit employer, personal email, or project-specific names into `src/`, `scripts/`, `skills/`, `references/`, `resources/`, or `tests/`. [validate_plugin.py](scripts/validate_plugin.py) fails closed on leaks.
- **Zero inline hedge tokens:** Never leave unresolved markers or uncertain prose inline; lift open risks or run tests to prove behavior.
- **Keep core runtime dependency-free:** Core modules under `src/omnigraph_ops/` use Python `>=3.11` stdlib only so `scripts/*.py` run cleanly via `uv run` or plain Python without heavy dependency trees.

## Repository Map
- `plugin.json`, `rules/AGENTS.md`, `skills/*/SKILL.md`, `references/*.md`, `resources/` — Antigravity plugin surface.
- `src/omnigraph_ops/` — strictly typed Python package (`schema_ir`, `cli_bridge`, `preflight`, `cost_estimator`, `rate_limit`, `extract_schema`, `embed_runner`, `wave_dedupe`, `batch_loader`, `verify_stream`, `manifest_check`, `local_tls`).
- `scripts/` — executable PEP-723 wrappers + `validate_plugin.py`.
- `tests/` — unit tests, synthetic negative-gate tests, and real `omnigraph` / `omnigraph-server` + HTTPS + Cedar qualification tests.

## Verification Gates (Run Before Every Commit)
```bash
uv run ruff check .
uv run mypy src tests scripts
uv run pytest -v
uv run scripts/validate_plugin.py
```
