"""Sharded parallel wrapper around `omnigraph embed` with atomic verified shard cache."""

from __future__ import annotations

import argparse
import json
import math
import os
import subprocess
import sys
import time
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, TypeGuard

from omnigraph_ops.config_io import atomic_write_json, atomic_write_text, sha256_bytes, sha256_text
from omnigraph_ops.errors import EXIT_LOAD, EXIT_PREFLIGHT, OmniOpsError
from omnigraph_ops.rate_limit import RateLimitGate, parse_retry_hint_seconds
from omnigraph_ops.schema_ir import parse_pg_schema


def validate_embedded_shard(
    emb_path: Path,
    src_rows: list[dict[str, Any]],
    expected_dim: int,
    target_by_type: dict[str, str],
) -> tuple[bool, str]:
    """Verify shard line count, (type, slug) order, finite dimensions, and nonzero L2 norm."""
    if not emb_path.exists():
        return False, "missing output file"
    try:
        lines = [ln for ln in emb_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    except OSError as exc:
        return False, f"read error: {exc}"

    if len(lines) != len(src_rows):
        return False, f"line count mismatch: got {len(lines)}, expected {len(src_rows)}"

    for idx, (line, src) in enumerate(zip(lines, src_rows, strict=True)):
        try:
            obj = json.loads(line)
        except json.JSONDecodeError as exc:
            return False, f"row {idx} invalid json: {exc}"
        node_type = obj.get("type")
        src_type = src.get("type")
        if node_type != src_type:
            return False, f"row {idx} type mismatch: {node_type} != {src_type}"
        data = obj.get("data") or {}
        src_slug = (src.get("data") or {}).get("slug")
        if data.get("slug") != src_slug:
            return False, f"row {idx} slug mismatch: {data.get('slug')} != {src_slug}"
        target_field = target_by_type.get(str(node_type), "embedding")
        vec = data.get(target_field)
        if not isinstance(vec, list) or len(vec) != expected_dim:
            got = len(vec) if isinstance(vec, list) else type(vec).__name__
            return False, f"row {idx} ({src_slug}) field {target_field} bad dim: {got} != {expected_dim}"
        sq = 0.0
        for v in vec:
            if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(float(v)):
                return False, f"row {idx} ({src_slug}) non-finite vector entry"
            fv = float(v)
            sq += fv * fv
        if sq <= 0.0:
            return False, f"row {idx} ({src_slug}) zero norm vector"
    return True, "ok"


ShardRunner = Callable[[list[str], dict[str, str]], subprocess.CompletedProcess[str]]


def _default_runner(cmd: list[str], env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, env=env, capture_output=True, text=True)


def run_one_shard(
    *,
    shard_idx: int,
    shard_raw_lines: list[str],
    shard_rows: list[dict[str, Any]],
    cache_dir: Path,
    spec_path: Path,
    spec_hash: str,
    expected_dim: int,
    target_by_type: dict[str, str],
    max_retries: int,
    env: dict[str, str],
    gate: RateLimitGate,
    bin_path: str = "omnigraph",
    runner: ShardRunner = _default_runner,
    reembed_all: bool = False,
) -> dict[str, Any]:
    shard_in = cache_dir / f"shard_{shard_idx:04d}.jsonl"
    shard_emb = cache_dir / f"shard_{shard_idx:04d}_emb.jsonl"
    shard_meta = cache_dir / f"shard_{shard_idx:04d}.meta.json"
    shard_tmp = cache_dir / f"shard_{shard_idx:04d}_emb.jsonl.tmp"

    payload_bytes = ("\n".join(shard_raw_lines) + "\n").encode("utf-8")
    input_hash = sha256_bytes(payload_bytes)
    expected_meta: dict[str, Any] = {
        "spec_hash": spec_hash,
        "input_hash": input_hash,
        "count": len(shard_rows),
    }

    if shard_meta.exists() and shard_emb.exists():
        try:
            existing_meta = json.loads(shard_meta.read_text(encoding="utf-8"))
            if existing_meta == expected_meta:
                ok, _ = validate_embedded_shard(shard_emb, shard_rows, expected_dim, target_by_type)
                if ok:
                    return {
                        "shard": shard_idx,
                        "rows": len(shard_rows),
                        "cached": True,
                        "attempts": 0,
                        "elapsed_sec": 0.0,
                        "emb_path": str(shard_emb),
                    }
        except (OSError, json.JSONDecodeError):
            pass

    shard_in.write_bytes(payload_bytes)
    t0 = time.monotonic()
    last_err = "unknown error"

    for attempt in range(max_retries):
        if shard_tmp.exists():
            shard_tmp.unlink(missing_ok=True)
        gate.wait_turn()
        cmd = [
            bin_path,
            "embed",
            "--input",
            str(shard_in),
            "--output",
            str(shard_tmp),
            "--spec",
            str(spec_path),
            "--json",
        ]
        if reembed_all:
            cmd.append("--reembed-all")

        proc = runner(cmd, env)
        if proc.returncode == 0:
            ok, reason = validate_embedded_shard(shard_tmp, shard_rows, expected_dim, target_by_type)
            if ok:
                gate.record_success()
                os.replace(shard_tmp, shard_emb)
                atomic_write_json(shard_meta, expected_meta, indent=None)
                return {
                    "shard": shard_idx,
                    "rows": len(shard_rows),
                    "cached": False,
                    "attempts": attempt + 1,
                    "elapsed_sec": round(time.monotonic() - t0, 3),
                    "emb_path": str(shard_emb),
                }
            last_err = f"validation failed: {reason}"
        else:
            stderr_tail = (proc.stderr or proc.stdout or "").strip()[-400:]
            last_err = f"exit {proc.returncode}: {stderr_tail}"
            if attempt + 1 < max_retries:
                low = last_err.lower()
                status = 429 if ("429" in low or "rate" in low or "quota" in low or parse_retry_hint_seconds(last_err) > 0) else 503
                gate.record_throttle(status_code=status, detail=last_err)
                continue

        if attempt + 1 < max_retries:
            gate.record_throttle(status_code=503, detail=last_err)

    raise OmniOpsError(f"Shard {shard_idx:04d} failed after {max_retries} attempts: {last_err}", EXIT_LOAD)


def _is_valid_vector(vec: Any, expected_dim: int) -> TypeGuard[list[float]]:
    if not isinstance(vec, list) or len(vec) != expected_dim:
        return False
    sq = 0.0
    for v in vec:
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(float(v)):
            return False
        fv = float(v)
        sq += fv * fv
    return sq > 0.0


def _load_prior_vector_map(
    prior_paths: Sequence[Path],
    expected_dim: int,
    target_by_type: dict[str, str],
    source_by_type: dict[str, str],
) -> dict[tuple[str, str, str], list[float]]:
    """Index valid prior vectors by `(type, slug, sha256(source_text))`."""
    index: dict[tuple[str, str, str], list[float]] = {}
    for ppath in prior_paths:
        if not ppath.exists():
            continue
        for ln in ppath.read_text(encoding="utf-8").splitlines():
            stripped = ln.strip()
            if not stripped:
                continue
            try:
                obj = json.loads(stripped)
            except json.JSONDecodeError:
                continue
            ntype = obj.get("type")
            data = obj.get("data")
            if not ntype or not isinstance(data, dict):
                continue
            slug = str(data.get("slug") or "")
            if not slug:
                continue
            tfield = target_by_type.get(str(ntype), "embedding")
            sfield = source_by_type.get(str(ntype), "text")
            vec = data.get(tfield)
            if not _is_valid_vector(vec, expected_dim):
                continue
            src_hash = sha256_text(str(data.get(sfield) or data.get("search_text") or ""))
            index[(str(ntype), slug, src_hash)] = vec
    return index


def run_embed_parallel(
    *,
    input_path: Path,
    output_path: Path,
    spec_path: Path,
    cache_dir: Path | None = None,
    shard_size: int = 250,
    workers: int = 12,
    max_retries: int = 10,
    min_interval_s: float = 0.0,
    provider: str = "",
    model: str = "",
    api_key_env: str = "",
    bin_path: str = "omnigraph",
    reembed_all: bool = False,
    prior_embeddings: Sequence[Path] | None = None,
    runner: ShardRunner = _default_runner,
    gate: RateLimitGate | None = None,
) -> dict[str, Any]:
    if shard_size <= 0 or workers <= 0 or max_retries <= 0:
        raise OmniOpsError("shard_size, workers, and max_retries must be positive", EXIT_PREFLIGHT)

    env = dict(os.environ)
    if provider:
        env["OMNIGRAPH_EMBED_PROVIDER"] = provider
    if model:
        env["OMNIGRAPH_EMBED_MODEL"] = model
    if api_key_env and not env.get(api_key_env, "").strip():
        raise OmniOpsError(f"Required embedding key env var {api_key_env!r} is unset", EXIT_PREFLIGHT)

    spec_bytes = spec_path.read_bytes()
    spec_hash = sha256_bytes(spec_bytes)
    spec_obj = json.loads(spec_bytes.decode("utf-8"))
    expected_dim = int(spec_obj.get("dimension", 0))
    if expected_dim <= 0:
        raise OmniOpsError(f"Invalid embedding dimension in {spec_path}: {expected_dim}", EXIT_PREFLIGHT)

    target_by_type: dict[str, str] = {}
    source_by_type: dict[str, str] = {}
    for type_name, cfg in (spec_obj.get("types") or {}).items():
        if isinstance(cfg, dict):
            if cfg.get("target"):
                target_by_type[str(type_name)] = str(cfg["target"])
            if cfg.get("source"):
                source_by_type[str(type_name)] = str(cfg["source"])

    raw_lines: list[str] = []
    parsed_rows: list[dict[str, Any]] = []
    for ln in input_path.read_text(encoding="utf-8").splitlines():
        stripped = ln.strip()
        if stripped:
            raw_lines.append(stripped)
            parsed_rows.append(json.loads(stripped))

    resolved_cache = cache_dir or Path(str(output_path) + ".shards")
    resolved_cache.mkdir(parents=True, exist_ok=True)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    if not raw_lines:
        atomic_write_text(output_path, "")
        return {
            "status": "PASS",
            "input": str(input_path),
            "output": str(output_path),
            "dimension": expected_dim,
            "input_rows": 0,
            "output_rows": 0,
            "reused_rows": 0,
            "embedded_rows": 0,
            "shards": 0,
            "cached_shards": 0,
            "elapsed_sec": 0.0,
        }

    # Incremental Stage 2 reuse: match unchanged (type, slug, source_text) against prior_embeddings
    # before sharding so deleting one document never shifts 250-row shard boundaries.
    prior_index = (
        _load_prior_vector_map(prior_embeddings, expected_dim, target_by_type, source_by_type)
        if (prior_embeddings and not reembed_all)
        else {}
    )
    reused_lines_by_pos: dict[int, str] = {}
    todo_positions: list[int] = []
    todo_raw_lines: list[str] = []
    todo_rows: list[dict[str, Any]] = []

    for pos, (rline, row) in enumerate(zip(raw_lines, parsed_rows, strict=True)):
        ntype = str(row.get("type") or "")
        data = row.get("data") or {}
        slug = str(data.get("slug") or "")
        sfield = source_by_type.get(ntype, "text")
        src_hash = sha256_text(str(data.get(sfield) or data.get("search_text") or ""))
        vec = prior_index.get((ntype, slug, src_hash))
        if vec is not None:
            tfield = target_by_type.get(ntype, "embedding")
            updated_row = {**row, "data": {**data, tfield: vec}}
            reused_lines_by_pos[pos] = json.dumps(updated_row, ensure_ascii=False)
        else:
            todo_positions.append(pos)
            todo_raw_lines.append(rline)
            todo_rows.append(row)

    shards: list[tuple[int, list[str], list[dict[str, Any]]]] = []
    for idx, start in enumerate(range(0, len(todo_raw_lines), shard_size)):
        end = start + shard_size
        shards.append((idx, todo_raw_lines[start:end], todo_rows[start:end]))

    active_gate = gate or RateLimitGate(min_interval_s=min_interval_s)
    t0 = time.monotonic()
    results_by_idx: dict[int, dict[str, Any]] = {}

    if shards:
        with ThreadPoolExecutor(max_workers=min(workers, len(shards))) as pool:
            futures = {
                pool.submit(
                    run_one_shard,
                    shard_idx=s_idx,
                    shard_raw_lines=s_lines,
                    shard_rows=s_rows,
                    cache_dir=resolved_cache,
                    spec_path=spec_path,
                    spec_hash=spec_hash,
                    expected_dim=expected_dim,
                    target_by_type=target_by_type,
                    max_retries=max_retries,
                    env=env,
                    gate=active_gate,
                    bin_path=bin_path,
                    runner=runner,
                    reembed_all=reembed_all,
                ): s_idx
                for s_idx, s_lines, s_rows in shards
            }
            for fut in as_completed(futures):
                res = fut.result()
                results_by_idx[int(res["shard"])] = res

    embedded_lines_by_pos: dict[int, str] = {}
    emb_cursor = 0
    for s_idx in range(len(shards)):
        emb_path = Path(results_by_idx[s_idx]["emb_path"])
        for ln in emb_path.read_text(encoding="utf-8").splitlines():
            stripped = ln.strip()
            if stripped:
                embedded_lines_by_pos[todo_positions[emb_cursor]] = stripped
                emb_cursor += 1

    if emb_cursor != len(todo_positions):
        raise OmniOpsError(f"Embedded line count {emb_cursor} != uncached line count {len(todo_positions)}", EXIT_LOAD)

    tmp_out = output_path.with_name(output_path.name + ".tmp")
    out_count = 0
    with tmp_out.open("w", encoding="utf-8") as outf:
        for pos in range(len(raw_lines)):
            line_out = reused_lines_by_pos.get(pos) or embedded_lines_by_pos.get(pos)
            if line_out is None:
                raise OmniOpsError(f"Missing assembled output row at index {pos}", EXIT_LOAD)
            outf.write(line_out + "\n")
            out_count += 1

    if out_count != len(raw_lines):
        raise OmniOpsError(f"Concatenated line count {out_count} != input line count {len(raw_lines)}", EXIT_LOAD)
    os.replace(tmp_out, output_path)

    elapsed = round(time.monotonic() - t0, 3)
    cached_count = sum(1 for r in results_by_idx.values() if r["cached"])
    return {
        "status": "PASS",
        "input": str(input_path),
        "output": str(output_path),
        "dimension": expected_dim,
        "input_rows": len(raw_lines),
        "output_rows": out_count,
        "reused_rows": len(reused_lines_by_pos),
        "embedded_rows": len(todo_positions),
        "shards": len(shards),
        "cached_shards": cached_count,
        "workers": min(workers, len(shards)) if shards else 0,
        "elapsed_sec": elapsed,
        "sec_per_row": round(elapsed / max(1, len(raw_lines)), 5),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Parallel sharded runner around `omnigraph embed`.")
    parser.add_argument("--input", required=True, help="Input JSONL path")
    parser.add_argument("--output", required=True, help="Output embedded JSONL path")
    parser.add_argument("--spec", default="", help="Embedding spec JSON path")
    parser.add_argument("--schema", default="", help="Optional schema.pg to derive embed spec automatically")
    parser.add_argument("--types", default="", help="Optional comma-separated node types for --schema spec")
    parser.add_argument("--cache", default="", help="Shard cache directory (default: <output>.shards)")
    parser.add_argument("--shard-size", type=int, default=250)
    parser.add_argument("--workers", type=int, default=12)
    parser.add_argument("--max-retries", type=int, default=10)
    parser.add_argument("--min-interval", type=float, default=0.0)
    parser.add_argument("--provider", default="", help="Override OMNIGRAPH_EMBED_PROVIDER")
    parser.add_argument("--model", default="", help="Override OMNIGRAPH_EMBED_MODEL")
    parser.add_argument("--api-key-env", default="", help="Env var name required to be set if non-empty")
    parser.add_argument("--reembed-all", action="store_true")
    parser.add_argument(
        "--prior-embeddings",
        action="append",
        default=[],
        help="Optional prior *_emb.jsonl files to reuse matching (type, slug, source_text) vectors cleanly",
    )
    parser.add_argument("--json-report", default="", help="Optional JSON summary output path")
    args = parser.parse_args(argv)

    try:
        if not args.spec and not args.schema:
            raise OmniOpsError("Either --spec or --schema is required", EXIT_PREFLIGHT)

        cache_dir = Path(args.cache) if args.cache else Path(args.output + ".shards")
        cache_dir.mkdir(parents=True, exist_ok=True)

        if args.spec:
            spec_path = Path(args.spec)
        else:
            schema = parse_pg_schema(Path(args.schema))
            selected = [t.strip() for t in args.types.split(",") if t.strip()] or None
            spec_obj = schema.embed_spec(selected)
            spec_path = cache_dir / "derived_embed_spec.json"
            atomic_write_json(spec_path, spec_obj)

        report = run_embed_parallel(
            input_path=Path(args.input),
            output_path=Path(args.output),
            spec_path=spec_path,
            cache_dir=cache_dir,
            shard_size=args.shard_size,
            workers=args.workers,
            max_retries=args.max_retries,
            min_interval_s=args.min_interval,
            provider=args.provider,
            model=args.model,
            api_key_env=args.api_key_env,
            reembed_all=args.reembed_all,
            prior_embeddings=[Path(p) for p in args.prior_embeddings],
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
