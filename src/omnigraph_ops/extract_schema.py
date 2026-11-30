"""Schema-driven structured entity extractor compiled from `schema.pg`."""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

from omnigraph_ops.config_io import atomic_write_json, load_yaml_or_json, sha256_text
from omnigraph_ops.cost_estimator import enforce_cost_gate, project_cost
from omnigraph_ops.errors import EXIT_PREFLIGHT, EXIT_VERIFY, OmniOpsError
from omnigraph_ops.rate_limit import RateLimitGate
from omnigraph_ops.schema_ir import SchemaIR, parse_pg_schema

INTERACTIONS_URL = "https://generativelanguage.googleapis.com/v1beta/interactions"


def validate_verbatim_quote(quote: str | None, source_text: str) -> str | None:
    """Return exact substring of source_text, or None if non-verbatim."""
    if not quote or not isinstance(quote, str):
        return None
    q = quote.strip()
    if not q:
        return None
    if q in source_text:
        return q
    if len(q) >= 2 and ((q[0] == '"' and q[-1] == '"') or (q[0] == "'" and q[-1] == "'")):
        inner = q[1:-1].strip()
        if inner and inner in source_text:
            return inner
    return None


def scrub_value(val: Any, patterns: list[tuple[re.Pattern[str], str]]) -> Any:
    if isinstance(val, str):
        out = val
        for pat, repl in patterns:
            out = pat.sub(repl, out)
        return re.sub(r"\s+", " ", out).strip()
    if isinstance(val, list):
        return [scrub_value(x, patterns) for x in val]
    return val


def call_interactions_rest(
    *,
    api_key: str,
    model: str,
    system_instruction: str,
    prompt: str,
    response_schema: dict[str, Any],
    service_tier: str = "standard",
    thinking_level: str = "low",
    gate: RateLimitGate | None = None,
    max_retries: int = 6,
    max_throttle_retries: int = 60,
    timeout_s: int = 90,
) -> tuple[dict[str, Any], dict[str, int]]:
    payload: dict[str, Any] = {
        "model": model,
        "store": False,
        "system_instruction": system_instruction,
        "input": prompt,
        "generation_config": {"thinking_level": thinking_level},
        "response_format": {
            "type": "text",
            "mime_type": "application/json",
            "schema": response_schema,
        },
    }
    if service_tier == "flex":
        payload["service_tier"] = "flex"

    data = json.dumps(payload).encode("utf-8")
    err_attempts = 0
    rl_attempts = 0
    last_err: Exception | None = None

    while True:
        if gate is not None:
            gate.wait_turn()
        req = urllib.request.Request(
            INTERACTIONS_URL,
            data=data,
            headers={
                "x-goog-api-key": api_key,
                "Content-Type": "application/json",
                "Api-Revision": "2026-05-20",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout_s) as resp:
                body = json.loads(resp.read().decode("utf-8"))
            parts = [
                part["text"]
                for step in body.get("steps", [])
                if step.get("type") == "model_output"
                for part in step.get("content", [])
                if part.get("type") == "text"
            ]
            parsed = json.loads("".join(parts).strip())
            if gate is not None:
                gate.record_success()
            usage = body.get("usage") or {}
            usage_clean = {
                "input_tokens": int(usage.get("total_input_tokens", 0)),
                "output_tokens": int(usage.get("total_output_tokens", 0)),
                "thought_tokens": int(usage.get("total_thought_tokens", 0)),
                "cached_tokens": int(usage.get("total_cached_tokens", 0)),
            }
            return parsed, usage_clean
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")
            retry_after = exc.headers.get("Retry-After") if exc.headers else None
            last_err = RuntimeError(f"HTTP {exc.code}: {err_body[:300]}")
            if exc.code in (429, 503):
                rl_attempts += 1
                if rl_attempts <= max_throttle_retries:
                    if gate is not None:
                        gate.record_throttle(
                            status_code=exc.code,
                            detail=err_body,
                            retry_after_header=retry_after,
                        )
                    else:
                        time.sleep(10.0)
                    continue
                raise OmniOpsError(str(last_err), EXIT_PREFLIGHT) from exc
            err_attempts += 1
            if (exc.code == 408 or exc.code >= 500) and err_attempts < max_retries:
                time.sleep(min(45.0, 1.5 * (2 ** (err_attempts - 1))))
                continue
            raise OmniOpsError(str(last_err), EXIT_PREFLIGHT) from exc
        except (json.JSONDecodeError, urllib.error.URLError, http.client.HTTPException, TimeoutError, OSError) as exc:
            last_err = exc
            err_attempts += 1
            if err_attempts < max_retries:
                time.sleep(min(45.0, 1.5 * (2 ** (err_attempts - 1))))
                continue
            raise OmniOpsError(f"Extraction API error after retries: {last_err}", EXIT_PREFLIGHT) from exc


def mock_extract_for_span(
    *,
    schema: SchemaIR,
    node_type: str,
    span_id: str,
    span_text: str,
    extractor_version: str,
) -> tuple[dict[str, Any], dict[str, int]]:
    """Deterministic offline extraction obeying compiled schema.pg types and constraints."""
    spec = schema.nodes[node_type]
    sentences = [s.strip() for s in re.split(r"(?<=[.!?])\s+", span_text.strip()) if len(s.strip()) >= 12]
    if not sentences and span_text.strip():
        sentences = [span_text.strip()[:180]]

    items: list[dict[str, Any]] = []
    for idx, sent in enumerate(sentences[:2]):
        row: dict[str, Any] = {}
        for pname, prop in spec.properties.items():
            if prop.vector_dim is not None or prop.base_type == "Blob":
                continue
            if pname == "slug":
                h8 = sha256_text(sent.lower())[:8]
                row[pname] = f"{span_id}:{extractor_version}:{h8}"
            elif pname == "quote":
                row[pname] = sent
            elif pname == "extracted_by":
                row[pname] = extractor_version
            elif prop.enum_values:
                row[pname] = prop.enum_values[0]
            elif prop.base_type == "String":
                row[pname] = sent if pname in ("statement", "text", "definition", "summary") else f"{node_type} {idx + 1}"
            elif prop.base_type == "Bool":
                row[pname] = True
            elif prop.base_type in ("I32", "I64", "U32", "U64"):
                row[pname] = idx + 1
            elif prop.base_type in ("F32", "F64"):
                row[pname] = 1.0
            elif prop.base_type == "Date":
                row[pname] = "2026-01-01"
            elif prop.base_type == "DateTime":
                row[pname] = "2026-01-01T00:00:00.000Z"
            elif prop.is_list:
                row[pname] = []
        items.append(row)

    usage = {
        "input_tokens": max(1, len(span_text) // 4),
        "output_tokens": max(1, sum(len(json.dumps(it)) for it in items) // 4),
        "thought_tokens": 0,
        "cached_tokens": 0,
    }
    return {"items": items}, usage


def run_schema_extraction(
    *,
    schema_path: Path,
    node_type: str,
    input_jsonl: Path,
    out_dir: Path,
    cache_dir: Path,
    extractor_version: str = "schema-v1",
    model: str = "gemini-3.8-flash",
    service_tier: str = "standard",
    thinking_level: str = "low",
    id_field: str = "slug",
    text_field: str = "text",
    parent_edge: str = "",
    quote_field: str = "quote",
    workers: int = 8,
    min_interval_s: float = 0.0,
    mock_llm: bool = False,
    api_key: str = "",
    system_prompt: str = "",
    hygiene_patterns: list[tuple[re.Pattern[str], str]] | None = None,
    pilot_metrics_path: Path | None = None,
    pilot_items: int = 0,
    max_usd: float | None = None,
    approve_over_budget: bool = False,
) -> dict[str, Any]:
    schema = parse_pg_schema(schema_path)
    if node_type not in schema.nodes:
        raise OmniOpsError(f"Node type {node_type!r} not declared in {schema_path}", EXIT_PREFLIGHT)

    spans: list[tuple[str, str, dict[str, Any]]] = []
    for ln in input_jsonl.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        obj = json.loads(ln)
        raw_data = obj.get("data") if isinstance(obj.get("data"), dict) else obj
        sid = str(raw_data.get(id_field) or "")
        stext = str(raw_data.get(text_field) or "")
        if not sid or not stext.strip():
            continue
        spans.append((sid, stext, raw_data))

    if pilot_metrics_path is not None and pilot_items > 0 and max_usd is not None:
        pdoc = load_yaml_or_json(pilot_metrics_path)
        raw_pusage = pdoc.get("usage")
        pusage: dict[str, Any] = raw_pusage if isinstance(raw_pusage, dict) else pdoc
        proj = project_cost(
            pilot_usage=pusage,
            pilot_items=pilot_items,
            corpus_items=len(spans),
            model=model,
            service_tier=service_tier,
        )
        enforce_cost_gate(proj, max_usd=max_usd, approve_over_budget=approve_over_budget)

    if not mock_llm and not api_key:
        raise OmniOpsError("GEMINI_API_KEY is unset; pass --mock-llm for offline testing", EXIT_PREFLIGHT)

    out_dir.mkdir(parents=True, exist_ok=True)
    cache_dir.mkdir(parents=True, exist_ok=True)

    spec = schema.nodes[node_type]
    auto_exclude = ["slug", "extracted_by"] if "extracted_by" in spec.properties else ["slug"]
    json_schema = schema.compile_extraction_json_schema(node_type, exclude_fields=auto_exclude)
    sys_inst = system_prompt or (
        f"Extract high-signal {node_type} records matching the provided JSON schema. "
        "Return items=[] for boilerplate. Keep quote as an exact contiguous substring of SOURCE_TEXT or null."
    )
    gate = RateLimitGate(min_interval_s=min_interval_s)
    scrubbers = hygiene_patterns or []

    def process_one(sid: str, stext: str, meta: dict[str, Any]) -> dict[str, Any]:
        content_hash = sha256_text(stext)
        cache_key = hashlib.sha256(
            f"{content_hash}\0{node_type}\0{extractor_version}\0{model if not mock_llm else 'mock'}".encode()
        ).hexdigest()[:20]
        cache_path = cache_dir / f"{cache_key}.json"
        if cache_path.exists():
            cached = json.loads(cache_path.read_text(encoding="utf-8"))
            cached["from_cache"] = True
            return dict(cached)

        if mock_llm:
            parsed, usage = mock_extract_for_span(
                schema=schema,
                node_type=node_type,
                span_id=sid,
                span_text=stext,
                extractor_version=extractor_version,
            )
        else:
            prompt = f"SOURCE_ID: {sid}\nMETADATA: {json.dumps({k: v for k, v in meta.items() if k != text_field and k != 'embedding'})}\n\nSOURCE_TEXT:\n{stext}"
            parsed, usage = call_interactions_rest(
                api_key=api_key,
                model=model,
                system_instruction=sys_inst,
                prompt=prompt,
                response_schema=json_schema,
                service_tier=service_tier,
                thinking_level=thinking_level,
                gate=gate,
            )

        rec = {
            "source_id": sid,
            "content_sha256": content_hash,
            "items": parsed.get("items", []),
            "usage": usage,
            "from_cache": False,
        }
        atomic_write_json(cache_path, rec, indent=None)
        return rec

    t0 = time.perf_counter()
    results_by_idx: dict[int, dict[str, Any]] = {}
    with ThreadPoolExecutor(max_workers=max(1, min(workers, len(spans) or 1))) as pool:
        futs = {
            pool.submit(process_one, sid, stext, meta): idx
            for idx, (sid, stext, meta) in enumerate(spans)
        }
        for fut in as_completed(futs):
            results_by_idx[futs[fut]] = fut.result()

    nodes_out: list[dict[str, Any]] = []
    edges_out: list[dict[str, Any]] = []
    seen_slugs: set[str] = set()
    usage_totals: Counter[str] = Counter()
    cache_hits = 0
    quotes_kept = 0
    quotes_dropped = 0
    schema_rejected = 0

    key_fields = schema.node_key_fields(node_type)
    primary_key = key_fields[0] if key_fields else "slug"

    for idx, (sid, stext, _) in enumerate(spans):
        rec = results_by_idx[idx]
        if rec.get("from_cache"):
            cache_hits += 1
        for k, v in (rec.get("usage") or {}).items():
            usage_totals[k] += int(v)

        for item in rec.get("items", []):
            if not isinstance(item, dict):
                continue
            cleaned = {k: scrub_value(v, scrubbers) for k, v in item.items()}

            if quote_field in spec.properties and quote_field in cleaned:
                raw_q = cleaned.get(quote_field)
                verified_q = validate_verbatim_quote(raw_q if isinstance(raw_q, str) else None, stext)
                if raw_q and verified_q is None:
                    quotes_dropped += 1
                elif verified_q is not None:
                    quotes_kept += 1
                cleaned[quote_field] = verified_q

            if "extracted_by" in spec.properties and "extracted_by" not in cleaned:
                cleaned["extracted_by"] = f"{model}:{extractor_version}"

            if primary_key not in cleaned or not cleaned.get(primary_key):
                digest = sha256_text(json.dumps(cleaned, sort_keys=True, ensure_ascii=False))[:8]
                cleaned[primary_key] = f"{sid}:{extractor_version}:{digest}"

            item_slug = str(cleaned[primary_key])
            if item_slug in seen_slugs:
                continue

            # Materialize @embed source if schema expects search_text or similar empty target
            errs = schema.validate_node_record(node_type, cleaned)
            if errs:
                schema_rejected += 1
                continue

            seen_slugs.add(item_slug)
            nodes_out.append({"type": node_type, "data": cleaned})
            if parent_edge:
                if parent_edge not in schema.edges:
                    raise OmniOpsError(f"Unknown --parent-edge {parent_edge!r} in {schema_path}", EXIT_VERIFY)
                edges_out.append({"edge": parent_edge, "from": item_slug, "to": sid, "data": {}})

    with (out_dir / "nodes.jsonl").open("w", encoding="utf-8") as nf:
        for row in nodes_out:
            nf.write(json.dumps(row, ensure_ascii=False) + "\n")
    with (out_dir / "edges.jsonl").open("w", encoding="utf-8") as ef:
        for row in edges_out:
            ef.write(json.dumps(row, ensure_ascii=False) + "\n")

    metrics = {
        "status": "PASS",
        "node_type": node_type,
        "model": "mock" if mock_llm else model,
        "service_tier": service_tier,
        "extractor_version": extractor_version,
        "spans_processed": len(spans),
        "cache_hits": cache_hits,
        "nodes_emitted": len(nodes_out),
        "edges_emitted": len(edges_out),
        "quotes_kept_verbatim": quotes_kept,
        "quotes_dropped_nonverbatim": quotes_dropped,
        "schema_rejected": schema_rejected,
        "usage": dict(usage_totals),
        "elapsed_sec": round(time.perf_counter() - t0, 3),
    }
    atomic_write_json(out_dir / "metrics.json", metrics)
    return metrics


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Compile JSON Schema from schema.pg and extract structured nodes.")
    parser.add_argument("--schema", required=True)
    parser.add_argument("--node-type", required=True)
    parser.add_argument("--input", required=True, help="Span JSONL input path")
    parser.add_argument("--out", required=True, help="Output directory")
    parser.add_argument("--cache", required=True, help="Content-addressed cache directory")
    parser.add_argument("--extractor-version", default="schema-v1")
    parser.add_argument("--model", default="gemini-3.8-flash")
    parser.add_argument("--service-tier", choices=["standard", "flex"], default="standard")
    parser.add_argument("--thinking-level", choices=["minimal", "low", "medium", "high"], default="low")
    parser.add_argument("--id-field", default="slug")
    parser.add_argument("--text-field", default="text")
    parser.add_argument("--parent-edge", default="")
    parser.add_argument("--quote-field", default="quote")
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--min-interval", type=float, default=0.0)
    parser.add_argument("--pilot-metrics", default="", help="Optional pilot metrics JSON for pre-flight cost gate")
    parser.add_argument("--pilot-items", type=int, default=0)
    parser.add_argument("--max-usd", type=float, default=None)
    parser.add_argument("--approve-over-budget", action="store_true")
    parser.add_argument("--mock-llm", action="store_true")
    args = parser.parse_args(argv)

    try:
        report = run_schema_extraction(
            schema_path=Path(args.schema),
            node_type=args.node_type,
            input_jsonl=Path(args.input),
            out_dir=Path(args.out),
            cache_dir=Path(args.cache),
            extractor_version=args.extractor_version,
            model=args.model,
            service_tier=args.service_tier,
            thinking_level=args.thinking_level,
            id_field=args.id_field,
            text_field=args.text_field,
            parent_edge=args.parent_edge,
            quote_field=args.quote_field,
            workers=args.workers,
            min_interval_s=args.min_interval,
            mock_llm=args.mock_llm,
            api_key=os.environ.get("GEMINI_API_KEY", "").strip(),
            pilot_metrics_path=Path(args.pilot_metrics) if args.pilot_metrics else None,
            pilot_items=args.pilot_items,
            max_usd=args.max_usd,
            approve_over_budget=args.approve_over_budget,
        )
        print(json.dumps(report, indent=2))
        return 0
    except OmniOpsError as exc:
        print(json.dumps({"status": "FAIL", "error": exc.detail}, indent=2))
        return exc.exit_code


if __name__ == "__main__":
    sys.exit(main())
