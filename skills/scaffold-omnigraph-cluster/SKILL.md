---
name: scaffold-omnigraph-cluster
description: Scaffold a Cedar branch-protected Omnigraph cluster, loopback HTTPS TLS gateway, decoupled source manifest contract, and Stage 0 preflight checks. Use when initializing a new Omnigraph project, hardening an unauthenticated server with Cedar policies, or validating cluster.yaml and schema/query contracts.
---

# Scaffold Omnigraph Cluster

Set up a repeatable, Cedar-enforced Omnigraph deployment where automated pipelines write only to unprotected review branches and `main` stays protected.

## Steps

1. **Inspect existing templates & sharp edges:**
   - Read [cedar-branch-workflow.md](../../references/cedar-branch-workflow.md) and [omnigraph-sharp-edges.md](../../references/omnigraph-sharp-edges.md).
   - Copy or adapt starter templates from `resources/`:
     - [cluster.template.yaml](../../resources/schemas/cluster.template.yaml) (hyphenated `graph_id` matching `^[a-zA-Z0-9-]{1,64}$`, env-var embedding API key, Cedar policy bindings)
     - [graph.policy.yaml](../../resources/cedar/graph.policy.yaml) (`protected_branches: [main]`; `pipelines` restricted to `unprotected`)
     - [server.policy.yaml](../../resources/cedar/server.policy.yaml)
     - [governance_template.gq](../../resources/queries/governance_template.gq) (`active_policies` + orphan checks)

2. **Enforce the decoupled source manifest contract (when ingesting external sources):**
   - Follow [source-manifest-contract.md](../../references/source-manifest-contract.md) so upstream connectors emit normalized `manifest.jsonl` + `coverage.json`.
   - Validate before downstream stages:
     ```bash
     uv run ../../scripts/manifest_check.py --manifest <manifest.jsonl> --coverage <coverage.json> --third-party-overrides <overrides.json>
     ```

3. **Serve locally with real bearer auth + HTTPS (when running `omnigraph-server`):**
   - `omnigraph` `0.17.1+` refuses `http://` endpoints on `provider: token` targets. Start `omnigraph-server` bound to loopback HTTP (`127.0.0.1:8081`) with `OMNIGRAPH_SERVER_BEARER_TOKENS_JSON`, then front it with [local_tls_gateway.py](../../scripts/local_tls_gateway.py):
     ```bash
     uv run ../../scripts/local_tls_gateway.py --listen 127.0.0.1:8443 --upstream 127.0.0.1:8081
     ```
   - Never pass `--writers-stopped` to `omnigraph cluster apply --config <dir>` (CLI rejects it with exit `64`).
   - Configure `~/.omnigraph/config.yaml` targets (`<name>-pipeline`, `<name>-admin`) pointing at `https://127.0.0.1:8443/` with `transport.tls.ca.file` referencing the printed `ca.pem`.

4. **Run Stage 0 fail-closed preflight:**
   ```bash
   uv run ../../scripts/preflight.py \
     --repo-root . \
     --schema schema.pg \
     --queries-dir queries \
     --config-dir . \
     --single-canon \
     --require-auth \
     --target <pipeline_target> \
     --graph <graph_id>
   ```
   Confirm `status == "PASS"` and exit code `0` (`exit 2` means a `.gitignore`, lint, `graph_id`, anonymous auth, or `main`-write permission guardrail tripped).
