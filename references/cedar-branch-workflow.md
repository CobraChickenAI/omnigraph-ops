# Cedar Branch-Write Workflow & Local HTTPS

## Separation of Duties
Enforce review-branch isolation at the server/direct policy boundary rather than relying on prompt instructions alone:
- **`admins`** (`act-admin`): full cluster + `branch_merge`, `schema_apply`, `maintain`, `reclaim` on `any` branch (including `protected_branches: [main]`).
- **`pipelines`** (`act-pipeline`): `read`, `export`, `invoke_query` on `any`; `change`, `branch_create`, `branch_delete` on **`unprotected`** branches only. Never `branch_merge` or `schema_apply`.
- **`readers`** (`act-reader`): `read`, `invoke_query` on `any`.

Templates live in `resources/cedar/graph.policy.yaml` and `resources/cedar/server.policy.yaml`.

## Local Loopback HTTPS Setup
The `omnigraph` `0.17.1` CLI refuses `http://` endpoints on `provider: token` targets. For local authenticated servers:
1. Apply the cluster bundle offline (`omnigraph cluster apply --config . --target ./cluster --as act-admin` — never pass `--writers-stopped` alongside `--config`, which fails with exit `64`).
2. Start `omnigraph-server` bound to loopback HTTP (`127.0.0.1:8081` or your configured port) with `OMNIGRAPH_SERVER_BEARER_TOKENS_JSON`.
3. Front it with `local_tls_gateway.py` (`--listen 127.0.0.1:8443 --upstream 127.0.0.1:8081`), which generates strict X.509 EC P-256 certs (`ca.pem`, `localhost.pem`) in `$OMNIGRAPH_HOME/local-tls`.
4. Register CLI targets in `$OMNIGRAPH_HOME/config.yaml` pointing `endpoint: https://127.0.0.1:8443/` with `transport.tls.ca.file` referencing `ca.pem` and `auth: {provider: token, source: {env: ...}}`.
5. Run `scripts/preflight.py --require-auth --target <pipeline_target> --graph <graph_id>` (reads protocol-2 `actor_id` and `actions | graph_wide`, rejects `http://` token targets, and confirms admin tokens cannot write `main`).

## Standard Review-Branch Lifecycle
1. Fork + load on review branch: `load_batches.py --from main --branch ingest/<batch_id> --mode merge`.
2. Verify fail-closed: `verify_stream.py --branch ingest/<batch_id> ...`.
3. Inspect delta: `omnigraph query -e 'branch diff ingest/<batch_id> into main' ...` and `branch merge ... dry run`.
4. Admin merge + cleanup:
   ```bash
   omnigraph mutate -e 'branch merge ingest/<batch_id> into main' --target <admin_target> --graph <graph_id> --json
   omnigraph branch delete ingest/<batch_id> --target <admin_target> --graph <graph_id>
   ```
5. Direct cluster lock recovery: if a direct writer leaves `lock_id` in `omnigraph cluster status --target <dir> --json`, confirm the server and all prior writers are stopped, then clear with `omnigraph cluster force-unlock <lock_id> --target <dir> --yes` (or pass `--force-unlock-stale` to `load_batches.py`). On `0.17.2+`, pass `--claim` for direct maintenance after stopping a server.
