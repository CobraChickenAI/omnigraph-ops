"""Schema-driven `@card`-safe chunked loader around `omnigraph load` with safe cluster lock checks."""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from omnigraph_ops.cli_bridge import (
    cluster_force_unlock,
    cluster_status,
    is_local_direct_target,
    parse_json_tail,
)
from omnigraph_ops.config_io import atomic_write_json
from omnigraph_ops.errors import EXIT_LOAD, EXIT_PREFLIGHT, OmniOpsError
from omnigraph_ops.schema_ir import SchemaIR, parse_pg_schema

NodeRecord = tuple[tuple[str, str], str, int]  # ((node_type, slug), raw_line, byte_len)
EdgeRecord = tuple[tuple[str, str], tuple[str, str], str, int, bool]  # (src_key, dst_key, raw_line, byte_len, is_required_card)


def load_jsonl_with_schema(
    path: Path,
    schema: SchemaIR,
) -> tuple[list[NodeRecord], list[EdgeRecord]]:
    """Parse JSONL nodes and edges keyed by typed `(type, slug)` using `schema.pg`."""
    endpoints = schema.edge_endpoints()
    nodes: list[NodeRecord] = []
    edges: list[EdgeRecord] = []

    for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        stripped = line.strip()
        if not stripped:
            continue
        obj = json.loads(stripped)
        raw_line = stripped + "\n"
        blen = len(raw_line.encode("utf-8"))

        if "edge" in obj:
            etype = str(obj["edge"])
            if etype not in endpoints:
                raise OmniOpsError(f"Unknown edge type {etype!r} in {path}:{lineno} (not in schema.pg)", EXIT_LOAD)
            src_type, dst_type = endpoints[etype]
            is_req = (schema.edges[etype].card_min or 0) >= 1
            edges.append(((src_type, str(obj["from"])), (dst_type, str(obj["to"])), raw_line, blen, is_req))
        elif "type" in obj:
            ntype = str(obj["type"])
            if ntype not in schema.nodes:
                raise OmniOpsError(f"Unknown node type {ntype!r} in {path}:{lineno} (not in schema.pg)", EXIT_LOAD)
            data = obj.get("data") or {}
            key_fields = schema.node_key_fields(ntype)
            slug = str(obj.get("id") or (data.get(key_fields[0]) if key_fields else data.get("slug")) or "")
            if not slug:
                raise OmniOpsError(f"Node row missing key in {path}:{lineno}: {stripped[:120]}", EXIT_LOAD)
            nodes.append(((ntype, slug), raw_line, blen))
        else:
            raise OmniOpsError(f"Unrecognized JSONL row in {path}:{lineno}: {stripped[:120]}", EXIT_LOAD)

    return nodes, edges


def plan_batches(
    *,
    nodes: Sequence[NodeRecord],
    edges: Sequence[EdgeRecord],
    batch_size: int = 800,
    edge_batch_size: int = 4000,
    max_entities: int = 6500,
    max_bytes: int = 22 * 1024 * 1024,
) -> list[tuple[str, list[str]]]:
    """Partition nodes and edges into `<8192`-entity, `<32 MiB` `@card`-safe batches."""
    if max_entities >= 8192:
        raise OmniOpsError(f"--max-entities must stay strictly < 8192 (got {max_entities})", EXIT_PREFLIGHT)
    if max_bytes >= 32 * 1024 * 1024:
        raise OmniOpsError(f"--max-bytes must stay strictly < 32 MiB (got {max_bytes})", EXIT_PREFLIGHT)

    node_pos = {nkey: idx for idx, (nkey, _, _) in enumerate(nodes)}
    all_node_keys = set(node_pos.keys())
    downward_edges_by_src: dict[tuple[str, str], list[int]] = {}
    intra_edges_by_src: dict[tuple[str, str], list[int]] = {}

    for e_idx, (src_key, dst_key, _, _, _) in enumerate(edges):
        src_idx = node_pos.get(src_key)
        if src_idx is None:
            continue
        dst_idx = node_pos.get(dst_key)
        # Edges pointing outside --nodes or backward to an earlier node in --nodes must
        # reserve byte budget and flush atomically in the same batch as src_key.
        if dst_idx is None or dst_idx < src_idx:
            downward_edges_by_src.setdefault(src_key, []).append(e_idx)
        else:
            intra_edges_by_src.setdefault(src_key, []).append(e_idx)

    batches: list[tuple[str, list[str]]] = []
    placed_edges: set[int] = set()
    loaded_node_keys: set[tuple[str, str]] = set()
    cur_nodes: list[NodeRecord] = []
    cur_down_bytes = 0
    cur_down_count = 0

    def flush_node_batch() -> None:
        nonlocal cur_nodes, cur_down_bytes, cur_down_count
        if not cur_nodes:
            return
        batch_keys = {nk for nk, _, _ in cur_nodes}
        batch_lines = [raw for _, raw, _ in cur_nodes]
        batch_count = len(cur_nodes)
        batch_bytes = sum(bl for _, _, bl in cur_nodes)

        for nk, _, _ in cur_nodes:
            for e_idx in downward_edges_by_src.get(nk, ()):
                if e_idx in placed_edges:
                    continue
                _, dst_key, eraw, ebl, is_req = edges[e_idx]
                if dst_key in all_node_keys and dst_key not in loaded_node_keys and dst_key not in batch_keys and is_req:
                    raise OmniOpsError(
                        f"Backward/downward required @card edge for {nk} -> {dst_key} has unloaded target",
                        EXIT_LOAD,
                    )
                if batch_count + 1 <= max_entities and batch_bytes + ebl <= max_bytes:
                    batch_lines.append(eraw)
                    placed_edges.add(e_idx)
                    batch_count += 1
                    batch_bytes += ebl
                elif is_req:
                    raise OmniOpsError(
                        f"Required @card edge for {nk} -> {dst_key} exceeded batch budget during flush",
                        EXIT_LOAD,
                    )

        for nk, _, _ in cur_nodes:
            for e_idx in intra_edges_by_src.get(nk, ()):
                if e_idx in placed_edges:
                    continue
                _, dst_key, eraw, ebl, _ = edges[e_idx]
                if (dst_key in loaded_node_keys or dst_key in batch_keys) and (
                    batch_count + 1 <= max_entities and batch_bytes + ebl <= max_bytes
                ):
                    batch_lines.append(eraw)
                    placed_edges.add(e_idx)
                    batch_count += 1
                    batch_bytes += ebl

        batches.append(("nodes", batch_lines))
        loaded_node_keys.update(batch_keys)
        cur_nodes = []
        cur_down_bytes = 0
        cur_down_count = 0

    for nkey, nraw, nbl in nodes:
        d_idxs = downward_edges_by_src.get(nkey, [])
        d_count = len(d_idxs)
        d_bytes = sum(edges[i][3] for i in d_idxs)
        unit_count = 1 + d_count
        unit_bytes = nbl + d_bytes
        if unit_count > max_entities or unit_bytes > max_bytes:
            raise OmniOpsError(
                f"Single node {nkey} + {d_count} required edges exceeds batch cap ({unit_count} rows, {unit_bytes} bytes)",
                EXIT_LOAD,
            )
        if cur_nodes and (
            len(cur_nodes) + 1 > batch_size
            or len(cur_nodes) + cur_down_count + unit_count > max_entities
            or sum(b for _, _, b in cur_nodes) + cur_down_bytes + unit_bytes > max_bytes
        ):
            flush_node_batch()
        cur_nodes.append((nkey, nraw, nbl))
        cur_down_count += d_count
        cur_down_bytes += d_bytes
    flush_node_batch()

    rem_indices = [i for i in range(len(edges)) if i not in placed_edges]
    edge_chunk: list[str] = []
    edge_bytes = 0
    for e_idx in rem_indices:
        _, _, eraw, ebl, _ = edges[e_idx]
        if edge_chunk and (
            len(edge_chunk) + 1 > edge_batch_size
            or len(edge_chunk) + 1 > max_entities
            or edge_bytes + ebl > max_bytes
        ):
            batches.append(("edges", edge_chunk))
            edge_chunk = []
            edge_bytes = 0
        edge_chunk.append(eraw)
        edge_bytes += ebl
    if edge_chunk:
        batches.append(("edges", edge_chunk))

    return batches


def _ensure_cluster_unlocked(target: str, *, force_unlock_stale: bool, bin_path: str) -> str | None:
    info = cluster_status(target, bin_path=bin_path)
    lock_id = info.get("lock_id")
    if not lock_id:
        return None
    if not force_unlock_stale:
        raise OmniOpsError(
            f"Direct cluster target {target!r} holds admission lock_id={lock_id!r}. "
            f"Ensure any server/writer stopped, then pass --force-unlock-stale or run "
            f"`omnigraph cluster force-unlock {lock_id} --target {target} --yes`.",
            EXIT_LOAD,
        )
    cluster_force_unlock(target, str(lock_id), bin_path=bin_path)
    return str(lock_id)


def run_load_batches(
    *,
    schema_path: Path,
    target: str,
    nodes_path: Path | None = None,
    edges_path: Path | None = None,
    graph: str = "",
    branch: str = "main",
    from_branch: str = "",
    actor: str = "",
    mode: str = "merge",
    batch_size: int = 800,
    edge_batch_size: int = 4000,
    max_entities: int = 6500,
    max_bytes: int = 22 * 1024 * 1024,
    index_after: bool = False,
    force_unlock_stale: bool = False,
    claim: bool = False,
    yes: bool = False,
    work_dir: Path | None = None,
    keep_batches: bool = False,
    bin_path: str = "omnigraph",
) -> dict[str, Any]:
    if nodes_path is None and edges_path is None:
        raise OmniOpsError("At least one of --nodes or --edges is required", EXIT_PREFLIGHT)

    schema = parse_pg_schema(schema_path)
    all_nodes: list[NodeRecord] = []
    all_edges: list[EdgeRecord] = []

    if nodes_path is not None:
        n_rows, m_edges = load_jsonl_with_schema(nodes_path, schema)
        all_nodes.extend(n_rows)
        all_edges.extend(m_edges)
    if edges_path is not None:
        n_extra, e_rows = load_jsonl_with_schema(edges_path, schema)
        all_nodes.extend(n_extra)
        all_edges.extend(e_rows)

    batches = plan_batches(
        nodes=all_nodes,
        edges=all_edges,
        batch_size=batch_size,
        edge_batch_size=edge_batch_size,
        max_entities=max_entities,
        max_bytes=max_bytes,
    )

    is_direct_cluster = bool(graph) and is_local_direct_target(target)
    if index_after and not is_local_direct_target(target):
        raise OmniOpsError("--index-after is direct-target only (0.16/0.17 served targets cannot run index build)", EXIT_PREFLIGHT)

    created_tmp = False
    if work_dir is not None:
        wdir = work_dir
        wdir.mkdir(parents=True, exist_ok=True)
    else:
        wdir = Path(tempfile.mkdtemp(prefix="omnigraph_ops_load_"))
        created_tmp = True

    t0 = time.monotonic()
    unlocked_ids: list[str] = []
    batch_reports: list[dict[str, Any]] = []
    index_res: dict[str, Any] | None = None

    try:
        if is_direct_cluster:
            cleared = _ensure_cluster_unlocked(target, force_unlock_stale=force_unlock_stale, bin_path=bin_path)
            if cleared:
                unlocked_ids.append(cleared)

        for b_idx, (kind, lines) in enumerate(batches, start=1):
            if is_direct_cluster:
                cleared = _ensure_cluster_unlocked(target, force_unlock_stale=force_unlock_stale, bin_path=bin_path)
                if cleared:
                    unlocked_ids.append(cleared)

            b_path = wdir / f"batch_{b_idx:04d}_{kind}.jsonl"
            payload = "".join(lines)
            b_path.write_text(payload, encoding="utf-8")

            cmd = [bin_path, "load", "--data", str(b_path), "--mode", mode, "--branch", branch, "--target", target, "--json"]
            if b_idx == 1 and from_branch:
                cmd.extend(["--from", from_branch])
            if graph:
                cmd.extend(["--graph", graph])
            if actor and is_direct_cluster:
                cmd.extend(["--as", actor])
            if claim:
                cmd.append("--claim")
            if yes:
                cmd.append("--yes")

            bt0 = time.monotonic()
            proc = subprocess.run(cmd, capture_output=True, text=True)
            if proc.returncode != 0:
                detail = ((proc.stdout or "") + "\n" + (proc.stderr or "")).strip()[-800:]
                raise OmniOpsError(f"omnigraph load failed on batch {b_idx} ({b_path}): {detail}", EXIT_LOAD)
            try:
                res = parse_json_tail(proc.stdout)
            except OmniOpsError:
                res = {"raw_stdout": proc.stdout.strip()[:300]}
            batch_reports.append({
                "batch": b_idx,
                "kind": kind,
                "records": len(lines),
                "bytes": len(payload.encode("utf-8")),
                "elapsed_sec": round(time.monotonic() - bt0, 3),
                "result": res,
            })

        if index_after:
            if is_direct_cluster:
                cleared = _ensure_cluster_unlocked(target, force_unlock_stale=force_unlock_stale, bin_path=bin_path)
                if cleared:
                    unlocked_ids.append(cleared)
            icmd = [bin_path, "index", "build", "--branch", branch, "--target", target, "--json"]
            if graph:
                icmd.extend(["--graph", graph])
            if actor and is_direct_cluster:
                icmd.extend(["--as", actor])
            iproc = subprocess.run(icmd, capture_output=True, text=True)
            if iproc.returncode != 0:
                raise OmniOpsError(
                    f"omnigraph index build failed: {(iproc.stderr or iproc.stdout).strip()[-500:]}",
                    EXIT_LOAD,
                )
            try:
                index_res = parse_json_tail(iproc.stdout)
            except OmniOpsError:
                index_res = {"raw_stdout": iproc.stdout.strip()[:300]}

        if is_direct_cluster:
            cleared = _ensure_cluster_unlocked(target, force_unlock_stale=force_unlock_stale, bin_path=bin_path)
            if cleared:
                unlocked_ids.append(cleared)
    finally:
        if created_tmp and not keep_batches:
            shutil.rmtree(wdir, ignore_errors=True)

    return {
        "status": "PASS",
        "target": target,
        "graph": graph or None,
        "branch": branch,
        "from_branch": from_branch or None,
        "mode": mode,
        "nodes_total": len(all_nodes),
        "edges_total": len(all_edges),
        "batches_executed": len(batches),
        "unlocked_cluster_locks": unlocked_ids,
        "index_built": index_after,
        "index_result": index_res,
        "elapsed_sec": round(time.monotonic() - t0, 3),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Schema-driven @card-safe Omnigraph chunked loader.")
    parser.add_argument("--schema", required=True, help="Path to schema.pg (single source of truth)")
    parser.add_argument("--nodes", default="", help="Input node (or mixed) JSONL path")
    parser.add_argument("--edges", default="", help="Optional input edge JSONL path")
    parser.add_argument("--target", required=True, help="Graph dir, cluster dir, or server target")
    parser.add_argument("--graph", default="", help="Graph ID for cluster/server targets")
    parser.add_argument("--as", dest="actor", default="", help="Actor ID for direct cluster operations")
    parser.add_argument("--branch", default="main")
    parser.add_argument("--from", dest="from_branch", default="", help="Fork missing --branch from base on batch 1")
    parser.add_argument("--mode", choices=["merge", "append", "overwrite"], default="merge")
    parser.add_argument("--batch-size", type=int, default=800)
    parser.add_argument("--edge-batch-size", type=int, default=4000)
    parser.add_argument("--max-entities", type=int, default=6500)
    parser.add_argument("--max-bytes", type=int, default=22 * 1024 * 1024)
    parser.add_argument("--index-after", action="store_true")
    parser.add_argument("--force-unlock-stale", action="store_true")
    parser.add_argument("--claim", action="store_true", help="Pass --claim on 0.17.2+ direct cluster writes")
    parser.add_argument("--yes", action="store_true")
    parser.add_argument("--work-dir", default="")
    parser.add_argument("--keep-batches", action="store_true")
    parser.add_argument("--json-report", default="")
    args = parser.parse_args(argv)

    try:
        report = run_load_batches(
            schema_path=Path(args.schema),
            target=args.target,
            nodes_path=Path(args.nodes) if args.nodes else None,
            edges_path=Path(args.edges) if args.edges else None,
            graph=args.graph,
            branch=args.branch,
            from_branch=args.from_branch,
            actor=args.actor,
            mode=args.mode,
            batch_size=args.batch_size,
            edge_batch_size=args.edge_batch_size,
            max_entities=args.max_entities,
            max_bytes=args.max_bytes,
            index_after=args.index_after,
            force_unlock_stale=args.force_unlock_stale,
            claim=args.claim,
            yes=args.yes,
            work_dir=Path(args.work_dir) if args.work_dir else None,
            keep_batches=args.keep_batches,
        )
        if args.json_report:
            atomic_write_json(Path(args.json_report), report)
        print(json.dumps(report, indent=2))
        return 0
    except OmniOpsError as exc:
        print(json.dumps({"status": "FAIL", "error": exc.detail}, indent=2))
        return exc.exit_code


if __name__ == "__main__":
    sys.exit(main())
