"""Fast float32/float64 pairwise cosine similarity and truthful citation screening."""

from __future__ import annotations

import argparse
import hashlib
import importlib
import json
import math
import operator
import os
import re
import sys
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

from omnigraph_ops.config_io import atomic_write_json, load_yaml_or_json
from omnigraph_ops.errors import EXIT_PREFLIGHT, OmniOpsError
from omnigraph_ops.extract_schema import call_interactions_rest
from omnigraph_ops.rate_limit import RateLimitGate

try:
    _np: Any = importlib.import_module("numpy")
except ImportError:
    _np = None

STOPWORDS = frozenset({
    "a", "an", "and", "are", "as", "at", "be", "by", "for", "from", "in",
    "into", "is", "it", "of", "on", "or", "that", "the", "this", "to", "with",
})

CITE_EXTRACTOR_VERSION = "cite-v1"

CITE_RESPONSE_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "results": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "cite_id": {"type": "string"},
                    "cites": {"type": "boolean"},
                    "note": {"type": "string"},
                },
                "required": ["cite_id", "cites", "note"],
            },
        }
    },
    "required": ["results"],
}

CITE_SYSTEM_INST = (
    "You verify whether an atomic assertion or claim explicitly cites, quotes, "
    "references, or engages a specific external reference document.\n"
    "Set cites=true ONLY if the claim clearly refers to that specific work, book, "
    "paper, or its named author in connection with that work.\n"
    "Set cites=false when overlap is merely generic domain vocabulary."
)


def has_numpy() -> bool:
    """Return True when the optional numpy fast path is importable."""
    return _np is not None


def _exact_unit(vec: Sequence[float]) -> list[float]:
    vals = [float(x) for x in vec]
    sq = sum(x * x for x in vals)
    if sq <= 0.0:
        return []
    inv = 1.0 / math.sqrt(sq)
    return [x * inv for x in vals]


def pairwise_cosine_candidates(
    anchors: Sequence[tuple[str, Sequence[float]]],
    pool: Sequence[tuple[str, Sequence[float]]],
    *,
    min_cosine: float = 0.75,
    top_k: int = 10,
    batch_size: int = 512,
    force_python: bool = False,
) -> dict[str, list[tuple[str, float]]]:
    """Return top-K `(pool_slug, exact_float64_cosine)` hits per anchor above `min_cosine`.

    Uses a batched `numpy` float32 matmul prefilter when available, then verifies
    exact float64 dot products against `min_cosine` so boundaries never drift.
    """
    norm_pool: list[tuple[str, list[float]]] = []
    for slug, vec in pool:
        uvec = _exact_unit(vec)
        if uvec:
            norm_pool.append((slug, uvec))

    results: dict[str, list[tuple[str, float]]] = {}
    if not anchors or not norm_pool:
        for slug, _ in anchors:
            results[slug] = []
        return results

    dim = len(norm_pool[0][1])
    pool_slugs = [s for s, _ in norm_pool]
    pool_vecs = [v for _, v in norm_pool]
    mul = operator.mul

    if _np is not None and not force_python and len(norm_pool) >= 2:
        pool_mat = _np.array(pool_vecs, dtype=_np.float32)
        p_norms = _np.linalg.norm(pool_mat, axis=1, keepdims=True)
        p_norms[p_norms == 0] = 1.0
        pool_mat /= p_norms
        pool_mat_t = _np.ascontiguousarray(pool_mat.T)

        norm_anchors: list[tuple[str, list[float]]] = []
        for a_slug, a_raw in anchors:
            uvec = _exact_unit(a_raw)
            if not uvec or len(uvec) != dim:
                results[a_slug] = []
            else:
                norm_anchors.append((a_slug, uvec))

        prefilter = float(min_cosine) - 1e-4
        for start in range(0, len(norm_anchors), max(1, batch_size)):
            chunk = norm_anchors[start : start + max(1, batch_size)]
            a_mat = _np.array([v for _, v in chunk], dtype=_np.float32)
            a_norms = _np.linalg.norm(a_mat, axis=1, keepdims=True)
            a_norms[a_norms == 0] = 1.0
            a_mat /= a_norms
            sims = a_mat @ pool_mat_t
            for row_i, (a_slug, a_uvec) in enumerate(chunk):
                hits = _np.flatnonzero(sims[row_i] >= prefilter)
                exact_hits: list[tuple[str, float]] = []
                for j in hits.tolist():
                    b_slug = pool_slugs[j]
                    if b_slug == a_slug:
                        continue
                    cos = sum(map(mul, a_uvec, pool_vecs[j]))
                    if cos >= min_cosine:
                        exact_hits.append((b_slug, round(cos, 6)))
                exact_hits.sort(key=lambda x: (-x[1], x[0]))
                results[a_slug] = exact_hits[:top_k]
        return results

    for a_slug, a_raw in anchors:
        a_uvec = _exact_unit(a_raw)
        if not a_uvec or len(a_uvec) != dim:
            results[a_slug] = []
            continue
        exact_hits_py: list[tuple[str, float]] = []
        for b_slug, b_uvec in norm_pool:
            if b_slug == a_slug:
                continue
            cos = sum(map(mul, a_uvec, b_uvec))
            if cos >= min_cosine:
                exact_hits_py.append((b_slug, round(cos, 6)))
        exact_hits_py.sort(key=lambda x: (-x[1], x[0]))
        results[a_slug] = exact_hits_py[:top_k]
    return results


def build_reference_profiles(
    ref_docs: Sequence[dict[str, Any]],
    *,
    extra_terms_by_slug: dict[str, list[str]] | None = None,
) -> list[tuple[str, list[str]]]:
    """Build normalized whole-phrase lexical profiles for third-party reference docs."""
    profiles: list[tuple[str, list[str]]] = []
    extra_map = extra_terms_by_slug or {}

    for doc in ref_docs:
        data = doc.get("data") if isinstance(doc.get("data"), dict) else doc
        if not isinstance(data, dict):
            continue
        tp_slug = str(data.get("slug") or "")
        if not tp_slug:
            continue
        raw_title = str(data.get("title") or tp_slug)
        no_ext = re.sub(r"\.(?:pdf|md|markdown|txt|text|docx|html|htm)$", "", raw_title, flags=re.IGNORECASE).strip()
        phrases: list[str] = []

        def _add_phrase(raw_p: str, target_phrases: list[str] = phrases) -> None:
            norm = re.sub(r"[^a-z0-9]+", " ", raw_p.lower()).strip()
            toks = [t for t in norm.split() if t not in STOPWORDS]
            if len(norm) >= 10 and len(toks) >= 2 and norm not in target_phrases:
                target_phrases.append(norm)

        _add_phrase(no_ext)
        _add_phrase(re.sub(r"\s*\[[^\]]+\]|\s*\([^)]+\)", "", no_ext))
        for part in re.split(r"[:\-_]+", no_ext):
            if len(part.strip()) >= 14:
                _add_phrase(part)

        for alias in data.get("citation_aliases") or extra_map.get(tp_slug) or []:
            norm_a = re.sub(r"[^a-z0-9]+", " ", str(alias).lower()).strip()
            if len(norm_a) >= 5 and norm_a not in phrases:
                phrases.append(norm_a)

        if phrases:
            profiles.append((tp_slug, phrases))
    return profiles


CiteVerifierFn = Callable[[list[dict[str, Any]]], tuple[dict[str, dict[str, Any]], dict[str, int]]]


def make_mock_cite_verifier() -> CiteVerifierFn:
    def _verify(batch: list[dict[str, Any]]) -> tuple[dict[str, dict[str, Any]], dict[str, int]]:
        out: dict[str, dict[str, Any]] = {}
        for item in batch:
            stmt = str(item.get("claim_text") or "").lower()
            phrase = str(item.get("matched_phrase") or "").lower()
            is_cite = bool(phrase and phrase in re.sub(r"[^a-z0-9]+", " ", stmt))
            out[str(item["cite_id"])] = {
                "cite_id": item["cite_id"],
                "cites": is_cite,
                "note": f"Matched reference phrase {phrase!r}" if is_cite else "No explicit citation",
            }
        return out, {"input_tokens": len(batch) * 60, "output_tokens": len(batch) * 20, "thought_tokens": 0}

    return _verify


def run_citation_screening(
    *,
    claims_jsonl: Path,
    references_jsonl: Path,
    out_dir: Path,
    cache_dir: Path | None = None,
    extra_terms_path: Path | None = None,
    edge_type: str = "AssertionCitesReference",
    batch_size: int = 20,
    workers: int = 4,
    model: str = "gemini-3.8-flash",
    service_tier: str = "standard",
    mock_llm: bool = False,
    api_key: str = "",
    verifier: CiteVerifierFn | None = None,
) -> dict[str, Any]:
    """Screen claims against third-party reference profiles and report honest audit counts."""
    claims: list[dict[str, Any]] = []
    for ln in claims_jsonl.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        obj = json.loads(ln)
        data = obj.get("data") if isinstance(obj.get("data"), dict) else obj
        if isinstance(data, dict) and data.get("slug"):
            claims.append(data)

    refs: list[dict[str, Any]] = []
    for ln in references_jsonl.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        obj = json.loads(ln)
        data = obj.get("data") if isinstance(obj.get("data"), dict) else obj
        if isinstance(data, dict) and data.get("slug"):
            refs.append(data)

    extra_terms: dict[str, list[str]] = {}
    if extra_terms_path and extra_terms_path.exists():
        raw_extra = load_yaml_or_json(extra_terms_path)
        for k, vals in raw_extra.items():
            if isinstance(vals, list):
                extra_terms[str(k)] = [str(v) for v in vals]

    ref_by_slug = {str(r["slug"]): r for r in refs}
    profiles = build_reference_profiles(refs, extra_terms_by_slug=extra_terms)
    pairs_evaluated = len(claims) * len(refs)

    out_dir.mkdir(parents=True, exist_ok=True)
    if cache_dir is not None:
        cache_dir.mkdir(parents=True, exist_ok=True)

    candidates: list[tuple[dict[str, Any], str, str, str]] = []
    for claim in claims:
        c_slug = str(claim["slug"])
        raw_txt = f"{claim.get('statement') or ''} {claim.get('quote') or ''} {claim.get('text') or ''}".lower()
        norm_txt = f" {re.sub(r'[^a-z0-9]+', ' ', raw_txt).strip()} "
        for tp_slug, phrases in profiles:
            matched = next((p for p in phrases if f" {p} " in norm_txt), None)
            if not matched:
                continue
            tp_title = str(ref_by_slug[tp_slug].get("title") or tp_slug)
            mode_tag = "mock" if (mock_llm or verifier is not None) else "live"
            c_hash = hashlib.sha256(
                f"{CITE_EXTRACTOR_VERSION}|{mode_tag}|{model}|{c_slug}|{tp_slug}|{raw_txt}|{tp_title}".encode()
            ).hexdigest()[:24]
            candidates.append((claim, tp_slug, matched, c_hash))

    verified: dict[tuple[str, str], dict[str, Any]] = {}
    uncached: list[tuple[dict[str, Any], str, str, str]] = []
    cached_hits = 0

    for claim, tp_slug, matched, c_hash in candidates:
        c_slug = str(claim["slug"])
        if cache_dir is not None:
            cpath = cache_dir / f"cite_{c_hash}.json"
            if cpath.exists():
                try:
                    cached = json.loads(cpath.read_text(encoding="utf-8"))
                    if (
                        isinstance(cached, dict)
                        and cached.get("cite_hash") == c_hash
                        and cached.get("version") == CITE_EXTRACTOR_VERSION
                        and isinstance(cached.get("cites"), bool)
                    ):
                        verified[(c_slug, tp_slug)] = {
                            "cites": bool(cached["cites"]),
                            "note": str(cached.get("note") or ""),
                        }
                        cached_hits += 1
                        continue
                except (OSError, json.JSONDecodeError):
                    pass
        uncached.append((claim, tp_slug, matched, c_hash))

    gate = RateLimitGate()
    if verifier is not None:
        v_fn = verifier
    elif mock_llm:
        v_fn = make_mock_cite_verifier()
    else:
        if not api_key and uncached:
            raise OmniOpsError("GEMINI_API_KEY is unset; pass --mock-llm for offline citation screening", EXIT_PREFLIGHT)

        def _live_verify(batch: list[dict[str, Any]]) -> tuple[dict[str, dict[str, Any]], dict[str, int]]:
            prompt_body = json.dumps(batch, ensure_ascii=False, indent=2)
            res, u = call_interactions_rest(
                api_key=api_key,
                model=model,
                system_instruction=CITE_SYSTEM_INST,
                prompt="Verify explicit reference citations:\n" + prompt_body,
                response_schema=CITE_RESPONSE_SCHEMA,
                service_tier=service_tier,
                gate=gate,
            )
            by_id = {str(r["cite_id"]): r for r in res.get("results", []) if "cite_id" in r}
            return by_id, u

        v_fn = _live_verify

    usage_totals: dict[str, int] = {"input_tokens": 0, "output_tokens": 0, "thought_tokens": 0}
    if uncached:
        payload_items = [
            {
                "cite_id": f"{claim['slug']}::{tp_slug}",
                "claim_slug": str(claim["slug"]),
                "claim_text": str(claim.get("statement") or claim.get("quote") or claim.get("text") or ""),
                "reference_slug": tp_slug,
                "reference_title": str(ref_by_slug[tp_slug].get("title") or tp_slug),
                "matched_phrase": matched,
                "_c_hash": c_hash,
            }
            for claim, tp_slug, matched, c_hash in uncached
        ]
        by_cid = {it["cite_id"]: it for it in payload_items}
        batches = [payload_items[i : i + batch_size] for i in range(0, len(payload_items), batch_size)]
        with ThreadPoolExecutor(max_workers=max(1, min(workers, len(batches)))) as pool:
            futs = [
                pool.submit(
                    v_fn,
                    [{k: v for k, v in it.items() if k != "_c_hash"} for it in ch],
                )
                for ch in batches
            ]
            for fut in as_completed(futs):
                res_map, u = fut.result()
                for uk, uv in u.items():
                    usage_totals[uk] = usage_totals.get(uk, 0) + int(uv)
                for cid, res_obj in res_map.items():
                    src_it = by_cid.get(cid)
                    if not src_it:
                        continue
                    c_slug = str(src_it["claim_slug"])
                    tp_slug = str(src_it["reference_slug"])
                    cites = bool(res_obj.get("cites", False))
                    note = str(res_obj.get("note") or "")
                    verified[(c_slug, tp_slug)] = {"cites": cites, "note": note}
                    if cache_dir is not None:
                        atomic_write_json(
                            cache_dir / f"cite_{src_it['_c_hash']}.json",
                            {
                                "version": CITE_EXTRACTOR_VERSION,
                                "cite_hash": src_it["_c_hash"],
                                "claim_slug": c_slug,
                                "reference_slug": tp_slug,
                                "cites": cites,
                                "note": note,
                            },
                            indent=None,
                        )

    edges: list[dict[str, Any]] = []
    for (c_slug, tp_slug), res_obj in sorted(verified.items()):
        if res_obj.get("cites"):
            edges.append({
                "edge": edge_type,
                "from": c_slug,
                "to": tp_slug,
                "data": {"note": res_obj.get("note") or ""},
            })

    cit_path = out_dir / "citations.jsonl"
    with cit_path.open("w", encoding="utf-8") as ef:
        for edge in edges:
            ef.write(json.dumps(edge, ensure_ascii=False) + "\n")

    audit = {
        "status": "PASS",
        "citations": {
            "pairs_evaluated": pairs_evaluated,
            "candidates_screened": len(candidates),
            "cached_hits": cached_hits,
            "uncached_verified": len(uncached),
            "found": len(edges),
        },
        "usage": usage_totals,
        "edges_path": str(cit_path),
    }
    atomic_write_json(out_dir / "relation_audit.json", audit)
    return audit


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Screen claims against external reference profiles cleanly.")
    parser.add_argument("--claims", required=True, help="Claims/Assertions JSONL path")
    parser.add_argument("--references", required=True, help="Third-party reference documents JSONL path")
    parser.add_argument("--out", required=True, help="Output directory for citations.jsonl and relation_audit.json")
    parser.add_argument("--cache", default="", help="Optional cache directory for cite_<hash>.json entries")
    parser.add_argument("--extra-terms", default="", help="Optional JSON/YAML mapping reference_slug -> [terms...]")
    parser.add_argument("--edge-type", default="AssertionCitesReference")
    parser.add_argument("--batch-size", type=int, default=20)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--model", default="gemini-3.8-flash")
    parser.add_argument("--service-tier", choices=["standard", "flex"], default="standard")
    parser.add_argument("--mock-llm", action="store_true")
    args = parser.parse_args(argv)

    try:
        report = run_citation_screening(
            claims_jsonl=Path(args.claims),
            references_jsonl=Path(args.references),
            out_dir=Path(args.out),
            cache_dir=Path(args.cache) if args.cache else None,
            extra_terms_path=Path(args.extra_terms) if args.extra_terms else None,
            edge_type=args.edge_type,
            batch_size=args.batch_size,
            workers=args.workers,
            model=args.model,
            service_tier=args.service_tier,
            mock_llm=args.mock_llm,
            api_key=os.environ.get("GEMINI_API_KEY", "").strip(),
        )
        print(json.dumps(report, indent=2))
        return 0
    except OmniOpsError as exc:
        print(json.dumps({"status": "FAIL", "error": exc.detail}, indent=2))
        return exc.exit_code


if __name__ == "__main__":
    sys.exit(main())
