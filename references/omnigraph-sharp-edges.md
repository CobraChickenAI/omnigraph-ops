# Omnigraph Operational Sharp Edges (`0.16.0` -> `0.17.1` -> `0.17.2-edge`)

## Version Compatibility Matrix

| Capability / Behavior | `0.16.0` | `0.17.0` / `0.17.1` | `0.17.2-edge` |
| :--- | :--- | :--- | :--- |
| Storage format written | `17` (`serves v14..v17`) | `18` (`serves v14..v18`) | `19` (`serves v14..v19`) |
| HTTP wire contract | `0.14` | `0.14` | `0.14` |
| `omnigraph-server --version` | Unsupported | Supported (`#1549`) | Supported |
| `graphs list --discovery` | N/A | Restored in `0.17.1` (`#1562`) | Supported |
| MCP read cap | Uncapped | `96 KiB` (`result_too_large`) | `96 KiB` |
| Direct write after server stop | `cluster force-unlock` if lock retained | `cluster force-unlock` if lock retained | Requires `--claim` on `main` (`#1593`/`#1594`) + ledger v4 |
| `cluster apply` `graph_id` validation | Caught at server boot | Refused at `cluster apply` (`#1491`) | Refused at `cluster apply` |

Always check `omnigraph version` (and `omnigraph-server --version` on `0.17+`). If the installed binary is newer than `0.17.1`, run `omnigraph skill show` to read the version-matched docs bundled inside the binary.

## Verified CLI, Schema & Query Traps

1. **`graph_id` hyphen rule:** Must match `^[a-zA-Z0-9-]{1,64}$`. Underscores fail (`target_incompatible`).
2. **`--config <dir>` vs `--target`:** `cluster validate`, `cluster plan`, and `cluster apply` require `--config` to point at the **directory** containing `cluster.yaml`, never the file path. `--config` supplies source definitions and never selects the target; `--target` selects the destination.
3. **`--as` rejected on direct `query` and omitted on `export`:** Even though `omnigraph query --help` and `omnigraph export --help` display `--as <ACTOR>`, `omnigraph query` on a direct cluster target fails at runtime with `"error": "query does not accept --as"`. `cli_bridge.py` omits `--as` on direct `query`/`export` calls automatically.
4. **BM25 alphanumeric token fusion:** Full-text indexing keeps alphanumeric compounds (`code101`, `ontology101`) fused as one token. Querying `"ontology"` alone returns `[]` on `"ontology101"`; query the full token or use `nearest` / `rrf`.
5. **Batch & merge 32 MiB ceilings:**
   - `omnigraph load` caps each atomic batch at **`8,192` entities** and **`32 MiB` Arrow memory** across all touched types (`load_batches.py` defaults to `6,500` entities / `22 MiB`).
   - `branch merge` enforces a fixed **`32 MiB` retained validation-key-byte limit** across commits since the merge base. Big initial rebuilds through review branches must stage intermediate layer merges.
6. **`@card(1..)` co-location & backward intra-file edges:** Nodes declaring an outgoing `@card(1..)` edge must land in the **same `load` batch** as their required edges, keyed by `(node_type, slug)` so cross-type slug collisions never mis-attach. Edges whose target appears **earlier** in `--nodes` (backward edges) or outside `--nodes` reserve their byte budget before flush so they never strand past `max_bytes`.
7. **Direct cluster admission locks & `--config` vs `--writers-stopped`:** Direct cluster writers acquire an admission lock (`lock_id`). Never blindly `force-unlock` a held lock; inspect `omnigraph cluster status --target <dir> --json` and only clear a matching lock after confirming all writers and servers have stopped. In `0.17.1+`, `omnigraph cluster apply --config <dir>` rejects `--writers-stopped` (`exit 64`); omit `--writers-stopped` whenever `--config` is passed.
8. **`index build` is direct-target only:** Served HTTP graphs fall back to exact scans when indexes are unbuilt; run `omnigraph index build` against the direct cluster directory while the server is stopped (with `--claim` on `0.17.2+`).
9. **Bearer tokens require HTTPS:** The `omnigraph` CLI refuses `http://` endpoints on `provider: token` targets in `0.17.1+`. Use `scripts/local_tls_gateway.py` (e.g. `https://127.0.0.1:8443/` -> `http://127.0.0.1:8081/`) with `transport.tls.ca.file` configured.
10. **Schema & timestamp format rules:**
    - Use `//` or `/* */` comments in `.pg` and `.gq` (never `#`).
    - Declare enums inline (`enum(a, b)`); lists contain scalars only (`[String]`, never `[MyEnum]`).
    - `DateTime` accepts millisecond precision (`.123Z` or `.123000Z`) and rejects 6-digit fractional microseconds (`.123456Z`).
    - System fields in `.gq` and edge constraints use `@id`, `@src`, `@dst` (`id`/`src`/`dst` name user properties).
    - `omnigraph load` has no default `--mode`; always pass `--mode merge|append|overwrite`.
    - `schema apply` is `main`-only (delete feature branches first) and refuses cluster-managed graphs (use `cluster apply`).
    - `nearest(...)` and `rrf(...)` require a trailing `limit N`.
    - JSON query/export rows omit null-valued properties.
11. **`omnigraph access --json` protocol 2 (`0.14` HTTP contract):** `access --json` returns `actor_id` (not `actor`) plus both branch-scoped `actions` and `graph_wide`; preflight checks the union `actions | graph_wide` against protected branch `main`.
