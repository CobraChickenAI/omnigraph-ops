"""Main-anchored priority-wave RRF deduplication with batched 3-pass Union-Find."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import operator
import os
import re
import sys
import time
from collections import Counter, defaultdict
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

from omnigraph_ops.config_io import atomic_write_json, load_yaml_or_json
from omnigraph_ops.errors import EXIT_PREFLIGHT, EXIT_VERIFY, OmniOpsError
from omnigraph_ops.extract_schema import call_interactions_rest
from omnigraph_ops.rate_limit import RateLimitGate
from omnigraph_ops.schema_ir import SchemaIR, parse_pg_schema

TOKEN_RE = re.compile(r"[a-z0-9]{2,}")

DEDUPE_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "decisions": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "item_id": {"type": "string"},
                    "action": {"type": "string", "enum": ["reuse", "create_new", "create_and_relate"]},
                    "target_slug": {"type": ["string", "null"]},
                    "relation_type": {"type": ["string", "null"]},
                    "reason": {"type": "string"},
                },
                "required": ["item_id", "action", "target_slug", "relation_type", "reason"],
            },
        }
    },
    "required": ["decisions"],
}

DEDUPE_SYSTEM = (
    "You adjudicate whether each proposed entity duplicates an existing canonical entity, "
    "relates to an existing entity, or represents a distinct new entity. "
    "Choose 'reuse' with target_slug only when the underlying entity is genuinely the same concept/thing."
)


def tokenize(text: str) -> set[str]:
    return set(TOKEN_RE.findall(text.lower()))


def jaccard_sim(a: set[str], b: set[str]) -> float:
    if not a or not b:
        return 0.0
    inter = len(a & b)
    return (inter / len(a | b)) if inter else 0.0


def unit_norm(vec: list[float]) -> list[float]:
    sq = sum(x * x for x in vec)
    if sq <= 0.0:
        raise OmniOpsError("Zero-norm embedding vector encountered during deduplication", EXIT_VERIFY)
    if abs(sq - 1.0) <= 1e-6:
        return vec
    inv = 1.0 / math.sqrt(sq)
    return [x * inv for x in vec]


def clean_slug(raw: str) -> str:
    s = re.sub(r"[^a-z0-9-]+", "-", raw.lower()).strip("-")
    return s[:96] or "unnamed"


def edge_dedupe_key(edge_obj: dict[str, Any], schema: SchemaIR) -> tuple[Any, ...]:
    etype = str(edge_obj["edge"])
    data = edge_obj.get("data") or {}
    extra_keys = schema.edge_key_fields(etype) if etype in schema.edges else ()
    if extra_keys:
        return (etype, edge_obj["from"], edge_obj["to"], *(data.get(k) for k in extra_keys))
    return (etype, edge_obj["from"], edge_obj["to"])


PoolEntry = tuple[str, str, list[float], set[str]]  # (slug, text, norm_vec, tokens)


def rank_rrf_candidates(
    p_vec: list[float],
    p_toks: set[str],
    cand_pool: list[PoolEntry],
    top_k: int = 5,
) -> tuple[float, float, list[dict[str, Any]]]:
    """Compute exact cosine + token-Jaccard Reciprocal Rank Fusion top-K candidates."""
    if not cand_pool:
        return 0.0, 0.0, []

    mul = operator.mul
    cos_scored: list[tuple[float, int]] = []
    jacc_scored: list[tuple[float, int]] = []
    for idx, (_, _, c_vec, c_toks) in enumerate(cand_pool):
        c_sim = sum(map(mul, p_vec, c_vec)) if (p_vec and c_vec) else 0.0
        j_sim = jaccard_sim(p_toks, c_toks)
        cos_scored.append((c_sim, idx))
        jacc_scored.append((j_sim, idx))

    cos_scored.sort(key=lambda x: x[0], reverse=True)
    jacc_scored.sort(key=lambda x: x[0], reverse=True)
    max_cos = cos_scored[0][0]
    max_jacc = jacc_scored[0][0]

    rrf_scores: dict[int, float] = defaultdict(float)
    cos_by_idx: dict[int, float] = {}
    jacc_by_idx: dict[int, float] = {}
    for rank, (score, idx) in enumerate(cos_scored[:30], start=1):
        cos_by_idx[idx] = score
        if score > 0.0:
            rrf_scores[idx] += 1.0 / (60 + rank)
    for rank, (score, idx) in enumerate(jacc_scored[:30], start=1):
        jacc_by_idx[idx] = score
        if score > 0.0:
            rrf_scores[idx] += 1.0 / (60 + rank)

    if not rrf_scores:
        return max_cos, max_jacc, []

    top_idxs = sorted(rrf_scores.keys(), key=lambda i: rrf_scores[i], reverse=True)[:top_k]
    cands: list[dict[str, Any]] = []
    for idx in top_idxs:
        c_slug, c_text, c_vec, c_toks = cand_pool[idx]
        c_val = cos_by_idx.get(idx)
        if c_val is None:
            c_val = sum(map(mul, p_vec, c_vec)) if (p_vec and c_vec) else 0.0
        j_val = jacc_by_idx.get(idx)
        if j_val is None:
            j_val = jaccard_sim(p_toks, c_toks)
        cands.append({
            "slug": c_slug,
            "snippet": c_text[:360],
            "cosine": round(c_val, 4),
            "jaccard": round(j_val, 4),
            "rrf_score": round(rrf_scores[idx], 5),
        })
    return max_cos, max_jacc, cands


AdjudicatorFn = Callable[[list[dict[str, Any]]], tuple[dict[str, dict[str, Any]], dict[str, int]]]


def make_mock_adjudicator(*, merge_cos: float = 0.92, relate_cos: float = 0.80) -> AdjudicatorFn:
    def _adj(batch: list[dict[str, Any]]) -> tuple[dict[str, dict[str, Any]], dict[str, int]]:
        out: dict[str, dict[str, Any]] = {}
        for item in batch:
            cands = item.get("candidates") or []
            top = cands[0] if cands else None
            if top and (top["cosine"] >= merge_cos or top["jaccard"] >= 0.75):
                out[item["item_id"]] = {
                    "item_id": item["item_id"],
                    "action": "reuse",
                    "target_slug": top["slug"],
                    "relation_type": None,
                    "reason": f"Mock merge cos={top['cosine']} jacc={top['jaccard']}",
                }
            elif top and top["cosine"] >= relate_cos:
                out[item["item_id"]] = {
                    "item_id": item["item_id"],
                    "action": "create_and_relate",
                    "target_slug": top["slug"],
                    "relation_type": "related",
                    "reason": f"Mock relate cos={top['cosine']}",
                }
            else:
                out[item["item_id"]] = {
                    "item_id": item["item_id"],
                    "action": "create_new",
                    "target_slug": None,
                    "relation_type": None,
                    "reason": "Mock distinct entity",
                }
        return out, {"input_tokens": len(batch) * 40, "output_tokens": len(batch) * 20, "thought_tokens": 0}

    return _adj


REVIEW_QUEUE_COS_DEFAULT = 0.90

VERSION_TOKEN_RE = re.compile(r"\b(?:v\d+(?:[._-]\d+)*|vol[-_\s]*\d+|part[-_\s]*\d+|phase[-_\s]*\d+)\b", re.IGNORECASE)

DEFAULT_VARIANT_MARKERS = (
    "plain-language",
    "transcript",
    "clean-room",
    "dossier",
    "spec",
    "specification",
    "visual",
    "baseline",
    "deep",
    "summary",
    "synthesis",
    "genealogy",
    "guide",
    "playbook",
    "rfc",
    "adr",
)

DEFAULT_OPPOSING_MARKER_PAIRS = (
    ("scale-up", "scale-out"),
    ("human-in-the-loop", "human-out-of-the-loop"),
    ("read-only", "read-write"),
    ("online", "offline"),
    ("sync", "async"),
    ("push", "pull"),
    ("centralized", "decentralized"),
)


def _norm_version_tokens(text: str) -> set[str]:
    return {
        re.sub(r"[^a-z0-9]+", "-", m.lower()).strip("-")
        for m in VERSION_TOKEN_RE.findall(text.lower())
        if re.sub(r"[^a-z0-9]+", "-", m.lower()).strip("-")
    }


def is_obviously_distinct_pair(
    etype: str,
    p_slug: str,
    p_label: str,
    c_slug: str,
    c_label: str,
    *,
    extra_opposing_pairs: Sequence[tuple[str, str]] = (),
    extra_variant_markers: Sequence[str] = (),
) -> bool:
    """Return True when a high-cosine unmerged pair represents clearly distinct siblings."""
    p_text = f"{p_slug} {p_label}".lower()
    c_text = f"{c_slug} {c_label}".lower()

    p_vers = _norm_version_tokens(p_text)
    c_vers = _norm_version_tokens(c_text)
    if (p_vers or c_vers) and p_vers != c_vers:
        return True

    for left, right in (*DEFAULT_OPPOSING_MARKER_PAIRS, *extra_opposing_pairs):
        if (left in p_text and right in c_text) or (right in p_text and left in c_text):
            return True

    if etype in ("Artifact", "Document", "ContentUnit"):
        p_norm = f"-{re.sub(r'[^a-z0-9]+', '-', p_text).strip('-')}-"
        c_norm = f"-{re.sub(r'[^a-z0-9]+', '-', c_text).strip('-')}-"
        markers = (*DEFAULT_VARIANT_MARKERS, *extra_variant_markers)
        p_marks = {w for w in markers if f"-{w}-" in p_norm}
        c_marks = {w for w in markers if f"-{w}-" in c_norm}
        if (p_marks or c_marks) and p_marks != c_marks:
            return True

    return False


def _item_cache_key(entry: dict[str, Any], model_id: str) -> str:
    """Position-independent Stage 3 cache key (excludes item_id/doc_pos)."""
    cand_sig = sorted(
        (str(c.get("slug") or ""), round(float(c.get("cosine") or 0.0), 4))
        for c in (entry.get("candidates") or [])
    )
    payload = {
        "model": model_id,
        "sys": DEDUPE_SYSTEM,
        "type": entry.get("type"),
        "proposed_slug": entry.get("proposed_slug"),
        "proposed_text": entry.get("proposed_text"),
        "candidates": cand_sig,
    }
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def _read_item_cache(entry: dict[str, Any], cache_dir: Path, model_id: str) -> dict[str, Any] | None:
    ipath = cache_dir / f"item_{_item_cache_key(entry, model_id)}.json"
    if not ipath.exists():
        return None
    try:
        obj = json.loads(ipath.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    if isinstance(obj, dict) and obj.get("action"):
        res = dict(obj)
        res["item_id"] = entry["item_id"]
        return res
    return None


def _write_item_cache(entry: dict[str, Any], dec: dict[str, Any], cache_dir: Path, model_id: str) -> None:
    ipath = cache_dir / f"item_{_item_cache_key(entry, model_id)}.json"
    if ipath.exists():
        return
    clean_dec = {k: v for k, v in dec.items() if k != "item_id"}
    atomic_write_json(ipath, clean_dec, indent=None)


def _unique_disambiguated_slug(base: str, seed: str, taken: set[str]) -> str:
    suffix = hashlib.sha256(seed.encode("utf-8")).hexdigest()[:6]
    cand = clean_slug(f"{base[:84]}-{suffix}")
    if cand not in taken:
        return cand
    n = 2
    while True:
        cand_n = clean_slug(f"{base[:80]}-{n}")
        if cand_n not in taken:
            return cand_n
        n += 1


def _load_alias_map(path: Path | None) -> tuple[dict[tuple[str, str], str], set[tuple[str, str]]]:
    alias_to_canon: dict[tuple[str, str], str] = {}
    forbidden: set[tuple[str, str]] = set()
    if path is None:
        return alias_to_canon, forbidden
    cfg = load_yaml_or_json(path)
    for etype, entries in (cfg.get("types") or {}).items():
        if not isinstance(entries, list):
            continue
        for entry in entries:
            canon = clean_slug(str(entry["canonical_slug"]))
            for al in entry.get("aliases") or []:
                alias_to_canon[(str(etype), clean_slug(str(al)))] = canon
            for fslug in entry.get("forbidden_duplicate_slugs") or []:
                fs = clean_slug(str(fslug))
                if fs != canon:
                    forbidden.add((str(etype), fs))
                    alias_to_canon.setdefault((str(etype), fs), canon)
    return alias_to_canon, forbidden


def _merge_monotonic_node(existing: dict[str, Any], incoming: dict[str, Any]) -> None:
    if incoming.get("date_first_seen") and (
        not existing.get("date_first_seen") or str(incoming["date_first_seen"]) < str(existing["date_first_seen"])
    ):
        existing["date_first_seen"] = incoming["date_first_seen"]
    if incoming.get("date_last_active") and (
        not existing.get("date_last_active") or str(incoming["date_last_active"]) > str(existing["date_last_active"])
    ):
        existing["date_last_active"] = incoming["date_last_active"]
    if isinstance(existing.get("aliases"), list) or isinstance(incoming.get("aliases"), list):
        merged = list(dict.fromkeys(list(existing.get("aliases") or []) + list(incoming.get("aliases") or [])))
        if merged:
            existing["aliases"] = merged


def run_wave_dedupe(
    *,
    schema_path: Path,
    candidates_jsonl: Path,
    out_dir: Path,
    cache_dir: Path,
    edges_jsonl: Path | None = None,
    main_export_jsonl: Path | None = None,
    aliases_path: Path | None = None,
    resolutions_path: Path | None = None,
    wave_size: int = 40,
    adjudicate_batch_size: int = 20,
    workers: int = 8,
    cos_threshold: float = 0.70,
    jacc_threshold: float = 0.35,
    ambiguous_cos: float = REVIEW_QUEUE_COS_DEFAULT,
    fail_on_ambiguous: bool = False,
    model: str = "gemini-3.8-flash",
    service_tier: str = "standard",
    mock_llm: bool = False,
    api_key: str = "",
    adjudicator: AdjudicatorFn | None = None,
    use_item_cache: bool = True,
    extra_opposing_pairs: Sequence[tuple[str, str]] = (),
    extra_variant_markers: Sequence[str] = (),
) -> dict[str, Any]:
    schema = parse_pg_schema(schema_path)
    embed_fields: dict[str, tuple[str, str]] = {}
    for nname, nspec in schema.nodes.items():
        for prop in nspec.properties.values():
            if prop.embed_source and prop.vector_dim is not None:
                embed_fields[nname] = (prop.name, prop.embed_source)
                break

    alias_to_canon, forbidden_slugs = _load_alias_map(aliases_path)
    resolutions: dict[str, str] = {}
    if resolutions_path and resolutions_path.exists():
        res_doc = load_yaml_or_json(resolutions_path)
        for k, v in (res_doc.get("resolutions") or {}).items():
            resolutions[str(k)] = clean_slug(str(v))

    canonical_nodes_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    canonical_slugs: dict[str, set[str]] = defaultdict(set)
    canonical_pool: dict[str, list[PoolEntry]] = defaultdict(list)
    seeded_from_main: set[tuple[str, str]] = set()

    def _text_for_node(ntype: str, data: dict[str, Any]) -> str:
        if ntype in embed_fields:
            _, src_col = embed_fields[ntype]
            if data.get(src_col):
                return str(data[src_col])
        for candidate_col in ("search_text", "name", "title", "statement", "question", "summary"):
            if data.get(candidate_col):
                return str(data[candidate_col])
        return str(data.get("slug") or "")

    def _vec_for_node(ntype: str, data: dict[str, Any]) -> list[float]:
        if ntype in embed_fields:
            vec_col, _ = embed_fields[ntype]
            raw_v = data.get(vec_col)
            if isinstance(raw_v, list) and raw_v:
                return unit_norm([float(x) for x in raw_v])
        raw_v = data.get("embedding")
        if isinstance(raw_v, list) and raw_v:
            return unit_norm([float(x) for x in raw_v])
        return []

    if main_export_jsonl and main_export_jsonl.exists():
        for ln in main_export_jsonl.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            obj = json.loads(ln)
            if "type" not in obj:
                continue
            ntype = str(obj["type"])
            data = obj.get("data") or {}
            slug = str(data.get("slug") or "")
            if not slug:
                continue
            stext = _text_for_node(ntype, data)
            vec = _vec_for_node(ntype, data)
            canonical_nodes_by_key[(ntype, slug)] = data
            canonical_slugs[ntype].add(slug)
            canonical_pool[ntype].append((slug, stext, vec, tokenize(stext)))
            seeded_from_main.add((ntype, slug))

    candidates: list[dict[str, Any]] = []
    for ln in candidates_jsonl.read_text(encoding="utf-8").splitlines():
        if not ln.strip():
            continue
        obj = json.loads(ln)
        if "type" in obj and isinstance(obj.get("data"), dict):
            candidates.append(obj)

    input_edges: list[dict[str, Any]] = []
    if edges_jsonl and edges_jsonl.exists():
        for ln in edges_jsonl.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                obj = json.loads(ln)
                if "edge" in obj:
                    input_edges.append(obj)

    out_dir.mkdir(parents=True, exist_ok=True)
    cache_dir.mkdir(parents=True, exist_ok=True)
    gate = RateLimitGate()

    cache_model = f"mock:{model}" if (mock_llm or adjudicator is not None) else model

    if adjudicator is not None:
        adj_fn = adjudicator
    elif mock_llm:
        adj_fn = make_mock_adjudicator()
    else:
        if not api_key:
            raise OmniOpsError("GEMINI_API_KEY is unset; pass --mock-llm for offline dedupe", EXIT_PREFLIGHT)

        def _live_adj(batch: list[dict[str, Any]]) -> tuple[dict[str, dict[str, Any]], dict[str, int]]:
            prompt_body = json.dumps(batch, ensure_ascii=False, indent=2)
            ckey = hashlib.sha256(f"{DEDUPE_SYSTEM}\0{cache_model}\0{prompt_body}".encode()).hexdigest()[:16]
            cpath = cache_dir / f"adj_{ckey}.json"
            if cpath.exists():
                cached = json.loads(cpath.read_text(encoding="utf-8"))
                decs = {d["item_id"]: d for d in cached.get("decisions", []) if "item_id" in d}
                return decs, dict(cached.get("usage") or {})
            res, u = call_interactions_rest(
                api_key=api_key,
                model=model,
                system_instruction=DEDUPE_SYSTEM,
                prompt="Adjudicate each item against candidates:\n" + prompt_body,
                response_schema=DEDUPE_SCHEMA,
                service_tier=service_tier,
                gate=gate,
            )
            payload = {"decisions": res.get("decisions", []), "usage": u}
            atomic_write_json(cpath, payload, indent=None)
            decs = {d["item_id"]: d for d in res.get("decisions", []) if "item_id" in d}
            return decs, u

        adj_fn = _live_adj

    usage_totals: Counter[str] = Counter()
    stats: Counter[str] = Counter()
    dedupe_log: list[dict[str, Any]] = []
    review_queue: list[dict[str, Any]] = []
    slug_remap: dict[tuple[str, str], str] = {}
    mutated_keys: set[tuple[str, str]] = set()
    relation_edges: list[dict[str, Any]] = []

    def run_adj_batches(queue: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
        if not queue:
            return {}
        merged: dict[str, dict[str, Any]] = {}
        remaining: list[dict[str, Any]] = []

        if use_item_cache:
            # 1. Check legacy batch cache adj_<sha16>.json first and hydrate item_*.json on hit.
            for idx in range(0, len(queue), adjudicate_batch_size):
                orig_chunk = queue[idx : idx + adjudicate_batch_size]
                prompt_body = json.dumps(orig_chunk, ensure_ascii=False, indent=2)
                b_hit: dict[str, dict[str, Any]] = {}
                for mkey in dict.fromkeys((cache_model, model)):
                    ckey = hashlib.sha256(f"{DEDUPE_SYSTEM}\0{mkey}\0{prompt_body}".encode()).hexdigest()[:16]
                    cpath = cache_dir / f"adj_{ckey}.json"
                    if cpath.exists():
                        try:
                            cached = json.loads(cpath.read_text(encoding="utf-8"))
                            by_id = {e["item_id"]: e for e in orig_chunk}
                            for d in cached.get("decisions", []):
                                iid = d.get("item_id")
                                if iid in by_id and d.get("action"):
                                    b_hit[iid] = d
                                    _write_item_cache(by_id[iid], d, cache_dir, cache_model)
                            stats["cache_batch_hits"] += len(b_hit)
                            break
                        except (OSError, json.JSONDecodeError):
                            b_hit = {}
                for entry in orig_chunk:
                    iid = entry["item_id"]
                    if iid in b_hit:
                        merged[iid] = b_hit[iid]
                    else:
                        # 2. Fall back to position-independent per-item cache item_<sha16>.json.
                        cached_item = _read_item_cache(entry, cache_dir, cache_model)
                        if cached_item is not None:
                            merged[iid] = cached_item
                            stats["cache_item_hits"] += 1
                        else:
                            remaining.append(entry)
        else:
            remaining = list(queue)

        if not remaining:
            return merged

        stats["adjudication_uncached_items"] += len(remaining)
        chunks = [remaining[i : i + adjudicate_batch_size] for i in range(0, len(remaining), adjudicate_batch_size)]
        stats["adjudication_api_calls"] += len(chunks)
        with ThreadPoolExecutor(max_workers=max(1, min(workers, len(chunks)))) as pool:
            futs = [pool.submit(adj_fn, ch) for ch in chunks]
            by_id_rem = {e["item_id"]: e for e in remaining}
            for fut in as_completed(futs):
                decs, u = fut.result()
                merged.update(decs)
                if use_item_cache:
                    for iid, dec in decs.items():
                        if iid in by_id_rem and dec.get("action"):
                            _write_item_cache(by_id_rem[iid], dec, cache_dir, cache_model)
                for uk, uv in u.items():
                    usage_totals[uk] += int(uv)
        return merged

    def maybe_queue_review(
        *,
        ntype: str,
        proposed_slug: str,
        proposed_label: str,
        max_sim: float,
        cands_list: list[dict[str, Any]],
        action_taken: str,
    ) -> None:
        if action_taken != "create_new" or max_sim < ambiguous_cos or not cands_list:
            return
        top_cand = str(cands_list[0].get("slug") or "")
        top_label = str(cands_list[0].get("snippet") or "")
        if is_obviously_distinct_pair(
            ntype,
            proposed_slug,
            proposed_label,
            top_cand,
            top_label,
            extra_opposing_pairs=extra_opposing_pairs,
            extra_variant_markers=extra_variant_markers,
        ):
            stats["review_queue_suppressed"] += 1
            return
        review_queue.append({
            "type": ntype,
            "proposed_slug": proposed_slug,
            "max_cos": round(float(max_sim), 4),
            "top_candidate": top_cand,
        })

    def register_new(ntype: str, final_slug: str, data: dict[str, Any], stext: str, vec: list[float], toks: set[str]) -> None:
        nd = dict(data)
        nd["slug"] = final_slug
        canonical_nodes_by_key[(ntype, final_slug)] = nd
        canonical_slugs[ntype].add(final_slug)
        canonical_pool[ntype].append((final_slug, stext, vec, toks))
        mutated_keys.add((ntype, final_slug))
        stats["created_new"] += 1

    def reuse_existing(ntype: str, target_slug: str, incoming_data: dict[str, Any], orig_slug: str, mode: str) -> None:
        slug_remap[(ntype, orig_slug)] = target_slug
        if (ntype, target_slug) in canonical_nodes_by_key:
            _merge_monotonic_node(canonical_nodes_by_key[(ntype, target_slug)], incoming_data)
            mutated_keys.add((ntype, target_slug))
        stats[mode] += 1

    t0 = time.perf_counter()
    total_waves = math.ceil(len(candidates) / max(1, wave_size)) if candidates else 0

    for w_idx in range(total_waves):
        w_items = candidates[w_idx * wave_size : (w_idx + 1) * wave_size]
        records: list[dict[str, Any]] = []
        inter_queue: list[dict[str, Any]] = []

        # Step W.1: Alias/resolution + inter-wave RRF lookup against prior waves + main
        for pos, obj in enumerate(w_items):
            ntype = str(obj["type"])
            data = dict(obj["data"])
            orig_slug = str(data["slug"])
            p_slug = clean_slug(orig_slug)
            stext = _text_for_node(ntype, data)
            vec = _vec_for_node(ntype, data)
            toks = tokenize(stext)
            item_id = f"{w_idx}:{pos}:{ntype}:{p_slug}"

            rec: dict[str, Any] = {
                "item_id": item_id,
                "ntype": ntype,
                "data": data,
                "orig_slug": orig_slug,
                "p_slug": p_slug,
                "stext": stext,
                "vec": vec,
                "toks": toks,
                "status": "pending",
                "final_slug": None,
            }
            records.append(rec)

            # Static resolution / alias map first
            res_key = f"{ntype}:{p_slug}"
            if res_key in resolutions:
                tgt = resolutions[res_key]
                if tgt in canonical_slugs[ntype]:
                    rec["final_slug"] = tgt
                    rec["status"] = "resolved_static"
                    reuse_existing(ntype, tgt, data, orig_slug, "static_resolution_merges")
                    continue

            if (ntype, p_slug) in alias_to_canon:
                canon = alias_to_canon[(ntype, p_slug)]
                if canon in canonical_slugs[ntype]:
                    rec["final_slug"] = canon
                    rec["status"] = "reused_alias"
                    reuse_existing(ntype, canon, data, orig_slug, "alias_merges")
                    dedupe_log.append({"type": ntype, "proposed": p_slug, "merged_into": canon, "mode": "alias_map"})
                    continue
                # Fold onto canonical slug even if not yet created
                p_slug = canon
                rec["p_slug"] = canon

            if (ntype, p_slug) in forbidden_slugs:
                raise OmniOpsError(f"Forbidden duplicate alias slug {p_slug!r} lacked canonical mapping", EXIT_VERIFY)

            if p_slug in canonical_slugs[ntype]:
                rec["final_slug"] = p_slug
                rec["status"] = "reused_exact"
                reuse_existing(ntype, p_slug, data, orig_slug, "exact_slug_reuses")
                dedupe_log.append({"type": ntype, "proposed": orig_slug, "merged_into": p_slug, "mode": "exact_slug"})
                continue

            if not canonical_pool[ntype]:
                rec["status"] = "create_new_interwave"
                continue

            max_cos, max_jacc, cands = rank_rrf_candidates(vec, toks, canonical_pool[ntype], top_k=5)
            if not cands or (max_cos < cos_threshold and max_jacc < jacc_threshold):
                rec["status"] = "create_new_interwave"
                continue

            rec["max_cos"] = max_cos
            rec["max_jacc"] = max_jacc
            rec["cands"] = cands
            inter_queue.append({
                "item_id": item_id,
                "type": ntype,
                "proposed_slug": p_slug,
                "proposed_text": stext[:500],
                "candidates": cands,
            })

        # Step W.2: Parallel batched inter-wave adjudication
        inter_decs = run_adj_batches(inter_queue)
        for rec in records:
            if rec["status"] != "pending":
                continue
            dec = inter_decs.get(rec["item_id"]) or {}
            act = dec.get("action")
            tgt_val = dec.get("target_slug")
            ntype = rec["ntype"]
            if act == "reuse" and isinstance(tgt_val, str) and tgt_val in canonical_slugs[ntype]:
                rec["final_slug"] = tgt_val
                rec["status"] = "reused_rrf"
                reuse_existing(ntype, tgt_val, rec["data"], rec["orig_slug"], "semantic_merges")
                dedupe_log.append({"type": ntype, "proposed": rec["p_slug"], "merged_into": tgt_val, "mode": "interwave_rrf"})
            elif act == "create_and_relate" and isinstance(tgt_val, str) and tgt_val in canonical_slugs[ntype]:
                rec["status"] = "create_and_relate_interwave"
                rec["relate_target"] = tgt_val
                rec["relation_type"] = dec.get("relation_type") or "related"
            else:
                maybe_queue_review(
                    ntype=ntype,
                    proposed_slug=rec["p_slug"],
                    proposed_label=rec["stext"],
                    max_sim=float(rec.get("max_cos", 0.0)),
                    cands_list=list(rec.get("cands") or []),
                    action_taken="create_new" if act in (None, "create_new") else str(act),
                )
                rec["status"] = "create_new_interwave"

        # Step W.3: Batched 3-pass intra-wave Union-Find resolution
        earlier_pool: dict[str, list[PoolEntry]] = defaultdict(list)
        intra_first: dict[tuple[str, str], dict[str, Any]] = {}
        used_tent: dict[str, set[str]] = {t: set(canonical_slugs[t]) for t in set(canonical_slugs) | {r["ntype"] for r in records}}
        intra_queue: list[dict[str, Any]] = []

        # Pass 1: Collect intra-wave candidate hits against earlier items in this wave
        for rec in records:
            if rec["final_slug"] is not None:
                continue
            ntype = rec["ntype"]
            p_slug = rec["p_slug"]
            if (ntype, p_slug) in intra_first:
                rec["_intra_exact_of"] = intra_first[(ntype, p_slug)]
                continue

            tent_slug = p_slug
            if tent_slug in used_tent[ntype]:
                tent_slug = _unique_disambiguated_slug(p_slug, rec["item_id"], used_tent[ntype])
            used_tent[ntype].add(tent_slug)
            rec["_tent_slug"] = tent_slug
            intra_first[(ntype, p_slug)] = rec

            max_i_cos, max_i_jacc, i_cands = rank_rrf_candidates(rec["vec"], rec["toks"], earlier_pool[ntype], top_k=5)
            if i_cands and (max_i_cos >= cos_threshold or max_i_jacc >= jacc_threshold):
                rec["_intra_meta"] = (max_i_cos, max_i_jacc, i_cands)
                intra_queue.append({
                    "item_id": rec["item_id"] + ":intra",
                    "type": ntype,
                    "proposed_slug": p_slug,
                    "proposed_text": rec["stext"][:500],
                    "candidates": i_cands,
                })
            earlier_pool[ntype].append((tent_slug, rec["stext"], rec["vec"], rec["toks"]))

        # Pass 2: Parallel batched adjudication
        intra_decs = run_adj_batches(intra_queue)

        # Pass 3: Deterministic Union-Find commit
        tent_to_final: dict[tuple[str, str], str] = {}

        def resolve_tent(et: str, sl: str, mapping: dict[tuple[str, str], str] = tent_to_final) -> str:
            cur = sl
            visited: set[str] = set()
            while (et, cur) in mapping and mapping[(et, cur)] != cur and cur not in visited:
                visited.add(cur)
                cur = mapping[(et, cur)]
            return cur

        for rec in records:
            if rec["final_slug"] is not None:
                continue
            ntype = rec["ntype"]
            if rec.get("_intra_exact_of") is not None:
                fslug = str(rec["_intra_exact_of"]["final_slug"])
                rec["final_slug"] = fslug
                reuse_existing(ntype, fslug, rec["data"], rec["orig_slug"], "exact_slug_reuses")
                dedupe_log.append({"type": ntype, "proposed": rec["orig_slug"], "merged_into": fslug, "mode": "intrawave_exact"})
                continue

            tent_slug = str(rec["_tent_slug"])
            idec = intra_decs.get(rec["item_id"] + ":intra") or {}
            iact = idec.get("action")
            itgt = idec.get("target_slug")

            if iact == "reuse" and isinstance(itgt, str) and (ntype, itgt) in tent_to_final:
                root = resolve_tent(ntype, itgt)
                if root in canonical_slugs[ntype]:
                    rec["final_slug"] = root
                    tent_to_final[(ntype, tent_slug)] = root
                    reuse_existing(ntype, root, rec["data"], rec["orig_slug"], "semantic_merges")
                    dedupe_log.append({"type": ntype, "proposed": rec["p_slug"], "merged_into": root, "mode": "intrawave_rrf"})
                    continue

            final_slug = tent_slug
            if final_slug in canonical_slugs[ntype]:
                final_slug = _unique_disambiguated_slug(rec["p_slug"], rec["item_id"], canonical_slugs[ntype])
            rec["final_slug"] = final_slug
            tent_to_final[(ntype, tent_slug)] = final_slug
            slug_remap[(ntype, rec["orig_slug"])] = final_slug
            register_new(ntype, final_slug, rec["data"], rec["stext"], rec["vec"], rec["toks"])

            if rec["status"] == "create_and_relate_interwave":
                rel_tgt = rec["relate_target"]
                rel_edge_name = f"{ntype}Relation"
                if rel_edge_name in schema.edges and rel_tgt != final_slug:
                    relation_edges.append({
                        "edge": rel_edge_name,
                        "from": final_slug,
                        "to": rel_tgt,
                        "data": {"relation": rec.get("relation_type") or "other"},
                    })
            elif iact == "create_and_relate" and isinstance(itgt, str) and (ntype, itgt) in tent_to_final:
                root = resolve_tent(ntype, itgt)
                rel_edge_name = f"{ntype}Relation"
                if rel_edge_name in schema.edges and root in canonical_slugs[ntype] and root != final_slug:
                    relation_edges.append({
                        "edge": rel_edge_name,
                        "from": final_slug,
                        "to": root,
                        "data": {"relation": idec.get("relation_type") or "other"},
                    })
            elif rec.get("_intra_meta") is not None:
                max_i_cos, _, i_cands = rec["_intra_meta"]
                maybe_queue_review(
                    ntype=ntype,
                    proposed_slug=rec["p_slug"],
                    proposed_label=rec["stext"],
                    max_sim=float(max_i_cos),
                    cands_list=list(i_cands),
                    action_taken="create_new" if iact in (None, "create_new") else str(iact),
                )

    # Remap input edges using typed (src_type, slug) -> final_slug and dedupe by schema @key tuple
    deduped_edges: dict[tuple[Any, ...], dict[str, Any]] = {}
    for edge in input_edges + relation_edges:
        etype = str(edge["edge"])
        src_str = str(edge["from"])
        dst_str = str(edge["to"])
        e_copy: dict[str, Any] = {
            "edge": etype,
            "from": src_str,
            "to": dst_str,
            "data": dict(edge.get("data") or {}),
        }
        if etype in schema.edges:
            src_t, dst_t = schema.edges[etype].src_type, schema.edges[etype].dst_type
            e_copy["from"] = slug_remap.get((src_t, src_str), src_str)
            e_copy["to"] = slug_remap.get((dst_t, dst_str), dst_str)
        ek = edge_dedupe_key(e_copy, schema)
        if ek not in deduped_edges:
            deduped_edges[ek] = e_copy

    # Emit mutated/created nodes only (so incremental runs anchored to main write minimal delta)
    emitted_nodes = [
        {"type": ntype, "data": canonical_nodes_by_key[(ntype, slug)]}
        for (ntype, slug) in sorted(mutated_keys)
    ]

    with (out_dir / "nodes.jsonl").open("w", encoding="utf-8") as nf:
        for row in emitted_nodes:
            nf.write(json.dumps(row, ensure_ascii=False) + "\n")
    with (out_dir / "edges.jsonl").open("w", encoding="utf-8") as ef:
        for row in deduped_edges.values():
            ef.write(json.dumps(row, ensure_ascii=False) + "\n")

    atomic_write_json(out_dir / "dedupe_log.json", dedupe_log)
    atomic_write_json(out_dir / "review_queue.json", review_queue)

    if fail_on_ambiguous and review_queue:
        raise OmniOpsError(
            f"{len(review_queue)} ambiguous high-similarity candidates require human decision in review_queue.json",
            EXIT_VERIFY,
        )

    metrics = {
        "status": "PASS",
        "candidates_in": len(candidates),
        "seeded_from_main": len(seeded_from_main),
        "nodes_emitted": len(emitted_nodes),
        "edges_emitted": len(deduped_edges),
        "review_queue_count": len(review_queue),
        "stats": dict(stats),
        "usage": dict(usage_totals),
        "elapsed_sec": round(time.perf_counter() - t0, 3),
    }
    atomic_write_json(out_dir / "dedupe_metrics.json", metrics)
    return metrics


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Main-anchored batched wave RRF deduplication.")
    parser.add_argument("--schema", required=True)
    parser.add_argument("--nodes", required=True, help="Candidate nodes JSONL")
    parser.add_argument("--edges", default="", help="Optional candidate edges JSONL")
    parser.add_argument("--main-export", default="", help="Optional main-branch export JSONL for incremental anchoring")
    parser.add_argument("--aliases", default="", help="Optional aliases YAML/JSON")
    parser.add_argument("--resolutions", default="", help="Optional prior human resolutions YAML/JSON")
    parser.add_argument("--out", required=True)
    parser.add_argument("--cache", required=True)
    parser.add_argument("--wave-size", type=int, default=40)
    parser.add_argument("--adjudicate-batch-size", type=int, default=20)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--cos-threshold", "--dedupe-min-cosine", dest="cos_threshold", type=float, default=0.70)
    parser.add_argument("--jacc-threshold", type=float, default=0.35)
    parser.add_argument("--ambiguous-cos", type=float, default=REVIEW_QUEUE_COS_DEFAULT)
    parser.add_argument("--fail-on-ambiguous", action="store_true")
    parser.add_argument("--model", default="gemini-3.8-flash")
    parser.add_argument("--service-tier", choices=["standard", "flex"], default="standard")
    parser.add_argument("--mock-llm", action="store_true")
    args = parser.parse_args(argv)

    try:
        report = run_wave_dedupe(
            schema_path=Path(args.schema),
            candidates_jsonl=Path(args.nodes),
            out_dir=Path(args.out),
            cache_dir=Path(args.cache),
            edges_jsonl=Path(args.edges) if args.edges else None,
            main_export_jsonl=Path(args.main_export) if args.main_export else None,
            aliases_path=Path(args.aliases) if args.aliases else None,
            resolutions_path=Path(args.resolutions) if args.resolutions else None,
            wave_size=args.wave_size,
            adjudicate_batch_size=args.adjudicate_batch_size,
            workers=args.workers,
            cos_threshold=args.cos_threshold,
            jacc_threshold=args.jacc_threshold,
            ambiguous_cos=args.ambiguous_cos,
            fail_on_ambiguous=args.fail_on_ambiguous,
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
