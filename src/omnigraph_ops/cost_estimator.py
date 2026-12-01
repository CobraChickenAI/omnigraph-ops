"""Mandatory pilot-to-corpus and multi-stage token/USD cost gate."""

from __future__ import annotations

import argparse
import json
import math
import sys
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

from omnigraph_ops.config_io import atomic_write_json, load_yaml_or_json
from omnigraph_ops.errors import EXIT_PREFLIGHT, OmniOpsError

BATCH_API_UNSUPPORTED_MSG = (
    "Batch API transport is not implemented; requests use synchronous interactive rates. "
    "Refusing to apply an unverified 0.5x discount."
)

# Official Gemini Developer API Standard Paid Tier USD per 1M tokens (thinking bills at output_per_1m).
DEFAULT_PRICING: dict[str, dict[str, Any]] = {
    "gemini-embedding-2": {"input_per_1m": 0.20, "output_per_1m": 0.0, "rate_source": "published"},
    "gemini-3.5-flash-lite": {"input_per_1m": 0.30, "output_per_1m": 2.50, "rate_source": "published"},
    "gemini-2.5-flash": {"input_per_1m": 0.30, "output_per_1m": 2.50, "rate_source": "published"},
    "gemini-2.5-pro": {"input_per_1m": 1.25, "output_per_1m": 10.00, "rate_source": "published"},
    "gemini-3-flash": {"input_per_1m": 0.75, "output_per_1m": 3.75, "rate_source": "published"},
    "gemini-3-pro": {"input_per_1m": 2.00, "output_per_1m": 12.00, "rate_source": "published"},
    "gemini-3.8-flash": {"input_per_1m": 0.75, "output_per_1m": 3.75, "rate_source": "published_intro"},
    "gemini-3.6-flash": {"input_per_1m": 0.75, "output_per_1m": 3.75, "rate_source": "published_intro"},
    "gemini-4-hydrogen": {"input_per_1m": 1.50, "output_per_1m": 7.50, "rate_source": "published"},
    "gemini-4-argon": {"input_per_1m": 2.00, "output_per_1m": 10.00, "rate_source": "published"},
}

INTRO_PRICING_SCHEDULE: dict[str, tuple[date, tuple[float, float], tuple[float, float]]] = {
    "gemini-3.8-flash": (date(2026, 12, 31), (0.75, 3.75), (1.50, 7.50)),
    "gemini-3.6-flash": (date(2026, 12, 31), (0.75, 3.75), (1.50, 7.50)),
}

TIER_MULTIPLIER: dict[str, float] = {
    "standard": 1.0,
    "flex": 0.5,
}


def reject_unimplemented_batch_api(flag_set: bool) -> None:
    """Fail closed (NotImplementedError) whenever Batch API discount is requested."""
    if flag_set:
        raise NotImplementedError(BATCH_API_UNSUPPORTED_MSG)


def resolve_model_rates(
    model: str,
    *,
    as_of: date | None = None,
    pricing_table: dict[str, dict[str, Any]] | None = None,
) -> tuple[float, float, str]:
    """Return (input_per_1m, output_per_1m, rate_source) using date-aware pricing."""
    eff_date = as_of or date.today()
    if pricing_table is not None:
        if model not in pricing_table:
            raise OmniOpsError(
                f"Model {model!r} missing from pricing table; pass --pricing-table JSON with explicit rates",
                EXIT_PREFLIGHT,
            )
        entry = pricing_table[model]
        return (
            float(entry["input_per_1m"]),
            float(entry["output_per_1m"]),
            str(entry.get("rate_source", "custom")),
        )

    if model in INTRO_PRICING_SCHEDULE:
        cutoff, intro_rates, post_rates = INTRO_PRICING_SCHEDULE[model]
        if eff_date <= cutoff:
            return intro_rates[0], intro_rates[1], "published_intro"
        return post_rates[0], post_rates[1], "published"

    if model not in DEFAULT_PRICING:
        raise OmniOpsError(
            f"Model {model!r} missing from pricing table; pass --pricing-table JSON with explicit rates",
            EXIT_PREFLIGHT,
        )
    entry = DEFAULT_PRICING[model]
    return (
        float(entry["input_per_1m"]),
        float(entry["output_per_1m"]),
        str(entry.get("rate_source", "published")),
    )


@dataclass(frozen=True)
class CostProjection:
    model: str
    service_tier: str
    rate_source: str
    pricing_effective_date: str
    pilot_items: int
    corpus_items: int
    cached_items: int
    billable_items: int
    scale_factor: float
    projected_input_tokens: int
    projected_output_tokens: int
    projected_thought_tokens: int
    input_rate_per_1m_usd: float
    output_rate_per_1m_usd: float
    projected_usd: float
    tier1_min_minutes: float
    alternatives: dict[str, dict[str, Any]]


def project_cost(
    *,
    pilot_usage: dict[str, Any],
    pilot_items: int,
    corpus_items: int,
    model: str,
    service_tier: str = "standard",
    batch_api: bool = False,
    cached_items: int = 0,
    as_of: date | None = None,
    pricing_table: dict[str, dict[str, Any]] | None = None,
    tier1_spend_cap_per_10m_usd: float = 10.0,
) -> CostProjection:
    """Scale pilot token usage to uncached corpus items with date-aware pricing."""
    reject_unimplemented_batch_api(batch_api or service_tier == "batch")
    if pilot_items <= 0 or corpus_items < 0 or cached_items < 0:
        raise OmniOpsError("pilot_items must be > 0 and corpus_items/cached_items >= 0", EXIT_PREFLIGHT)
    if service_tier not in TIER_MULTIPLIER:
        raise OmniOpsError(
            f"Unsupported service_tier={service_tier!r}; expected one of {sorted(TIER_MULTIPLIER)}",
            EXIT_PREFLIGHT,
        )

    eff_date = as_of or date.today()
    in_rate, out_rate, rate_source = resolve_model_rates(model, as_of=eff_date, pricing_table=pricing_table)
    billable_items = max(0, corpus_items - cached_items)
    scale = billable_items / pilot_items
    p_in = int(round(int(pilot_usage.get("input_tokens", 0)) * scale))
    p_out = int(round(int(pilot_usage.get("output_tokens", 0)) * scale))
    p_tht = int(round(int(pilot_usage.get("thought_tokens", 0)) * scale))

    def calc_usd(r_in: float, r_out: float, tier_name: str) -> float:
        mult = TIER_MULTIPLIER[tier_name]
        raw = ((p_in / 1_000_000.0) * r_in) + (((p_out + p_tht) / 1_000_000.0) * r_out)
        return round(raw * mult, 6)

    projected_usd = calc_usd(in_rate, out_rate, service_tier)
    tier1_min_minutes = round((projected_usd / max(0.01, tier1_spend_cap_per_10m_usd)) * 10.0, 2)

    table_keys = list(pricing_table.keys()) if pricing_table is not None else list(DEFAULT_PRICING.keys())
    alts: dict[str, dict[str, Any]] = {}
    for alt_model in table_keys:
        if alt_model == "gemini-embedding-2":
            continue
        alt_in, alt_out, alt_src = resolve_model_rates(alt_model, as_of=eff_date, pricing_table=pricing_table)
        alts[alt_model] = {
            "standard_usd": calc_usd(alt_in, alt_out, "standard"),
            "flex_usd": calc_usd(alt_in, alt_out, "flex"),
            "input_rate_per_1m_usd": alt_in,
            "output_rate_per_1m_usd": alt_out,
            "rate_source": alt_src,
        }

    return CostProjection(
        model=model,
        service_tier=service_tier,
        rate_source=rate_source,
        pricing_effective_date=eff_date.isoformat(),
        pilot_items=pilot_items,
        corpus_items=corpus_items,
        cached_items=cached_items,
        billable_items=billable_items,
        scale_factor=round(scale, 4),
        projected_input_tokens=p_in,
        projected_output_tokens=p_out,
        projected_thought_tokens=p_tht,
        input_rate_per_1m_usd=in_rate,
        output_rate_per_1m_usd=out_rate,
        projected_usd=projected_usd,
        tier1_min_minutes=tier1_min_minutes,
        alternatives=alts,
    )


def estimate_pipeline_cost(
    *,
    l2_units: int,
    rel_pairs: int = 0,
    l3_docs: int = 0,
    l3_dedupe_items: int | None = None,
    l2_model: str = "gemini-3.8-flash",
    rel_model: str = "gemini-3.8-flash",
    l3_model: str = "gemini-3.8-flash",
    l3_dedupe_model: str = "gemini-3.5-flash-lite",
    service_tier: str = "standard",
    batch_api: bool = False,
    dedupe_min_cosine: float = 0.70,
    l2_cached: int = 0,
    rel_cached: int = 0,
    l3_cached: int = 0,
    l3_dedupe_cached: int = 0,
    l2_input_per_unit: int = 950,
    l2_output_and_thought_per_unit: int = 1200,
    rel_input_per_pair: int = 240,
    rel_output_and_thought_per_pair: int = 160,
    rel_batch_size: int = 20,
    rel_prompt_overhead_per_batch: int = 700,
    rel_thinking_per_batch: int = 1200,
    l3_input_per_doc: int = 1800,
    l3_output_and_thought_per_doc: int = 8500,
    l3_dedupe_input_per_item: int = 480,
    l3_dedupe_output_and_thought_per_item: int = 220,
    l3_dedupe_batch_size: int = 20,
    l3_dedupe_prompt_overhead_per_batch: int = 750,
    l3_dedupe_thinking_per_batch: int = 1000,
    as_of: date | None = None,
    pricing_table: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Estimate multi-stage L2/Relations/L3/L3-Dedupe cost with split model routing and warm cache credit."""
    reject_unimplemented_batch_api(batch_api or service_tier == "batch")
    if service_tier not in TIER_MULTIPLIER:
        raise OmniOpsError(
            f"Unsupported service_tier={service_tier!r}; expected one of {sorted(TIER_MULTIPLIER)}",
            EXIT_PREFLIGHT,
        )
    mult = TIER_MULTIPLIER[service_tier]
    eff_date = as_of or date.today()

    def _stage_cost(
        *,
        stage: str,
        model: str,
        total_units: int,
        cached_units: int,
        in_toks: int,
        out_toks: int,
        api_calls: int,
    ) -> dict[str, Any]:
        in_rate, out_rate, rate_src = resolve_model_rates(model, as_of=eff_date, pricing_table=pricing_table)
        usd = round(mult * ((in_toks / 1_000_000.0) * in_rate + (out_toks / 1_000_000.0) * out_rate), 6)
        return {
            "stage": stage,
            "model": model,
            "rate_source": rate_src,
            "total_units": total_units,
            "cached_units": min(total_units, cached_units),
            "uncached_units": max(0, total_units - cached_units),
            "api_calls": api_calls,
            "input_tokens": in_toks,
            "output_and_thought_tokens": out_toks,
            "input_rate_per_1m_usd": in_rate,
            "output_rate_per_1m_usd": out_rate,
            "estimated_usd": usd,
        }

    l2_uncached = max(0, l2_units - l2_cached)
    rel_uncached = max(0, rel_pairs - rel_cached)
    rel_calls = math.ceil(rel_uncached / max(1, rel_batch_size)) if rel_uncached else 0
    l3_uncached = max(0, l3_docs - l3_cached)

    # Estimate expected Stage 3 dedupe candidates (~6 per uncached L3 doc unless explicitly passed).
    est_dedupe_total = l3_dedupe_items if l3_dedupe_items is not None else l3_docs * 6
    dedupe_uncached = max(0, est_dedupe_total - l3_dedupe_cached)
    dedupe_calls = math.ceil(dedupe_uncached / max(1, l3_dedupe_batch_size)) if dedupe_uncached else 0

    stages = {
        "l2_extraction": _stage_cost(
            stage="l2_extraction",
            model=l2_model,
            total_units=l2_units,
            cached_units=l2_cached,
            in_toks=l2_uncached * l2_input_per_unit,
            out_toks=l2_uncached * l2_output_and_thought_per_unit,
            api_calls=l2_uncached,
        ),
        "l2_relations": _stage_cost(
            stage="l2_relations",
            model=rel_model,
            total_units=rel_pairs,
            cached_units=rel_cached,
            in_toks=(rel_uncached * rel_input_per_pair) + (rel_calls * rel_prompt_overhead_per_batch),
            out_toks=(rel_uncached * rel_output_and_thought_per_pair) + (rel_calls * rel_thinking_per_batch),
            api_calls=rel_calls,
        ),
        "l3_synthesis": _stage_cost(
            stage="l3_synthesis",
            model=l3_model,
            total_units=l3_docs,
            cached_units=l3_cached,
            in_toks=l3_uncached * l3_input_per_doc,
            out_toks=l3_uncached * l3_output_and_thought_per_doc,
            api_calls=l3_uncached,
        ),
        "l3_dedupe": _stage_cost(
            stage="l3_dedupe",
            model=l3_dedupe_model,
            total_units=est_dedupe_total,
            cached_units=l3_dedupe_cached,
            in_toks=(dedupe_uncached * l3_dedupe_input_per_item) + (dedupe_calls * l3_dedupe_prompt_overhead_per_batch),
            out_toks=(dedupe_uncached * l3_dedupe_output_and_thought_per_item) + (dedupe_calls * l3_dedupe_thinking_per_batch),
            api_calls=dedupe_calls,
        ),
    }

    total_usd = round(sum(float(s["estimated_usd"]) for s in stages.values()), 6)
    return {
        "status": "PASS",
        "mode": "multi_stage",
        "service_tier": service_tier,
        "batch_api": False,
        "pricing_effective_date": eff_date.isoformat(),
        "dedupe_min_cosine": dedupe_min_cosine,
        "models": {
            "l2_model": l2_model,
            "rel_model": rel_model,
            "l3_model": l3_model,
            "l3_dedupe_model": l3_dedupe_model,
        },
        "stages": stages,
        "projected_usd": total_usd,
    }


def enforce_cost_gate(
    projection: CostProjection | dict[str, Any],
    *,
    max_usd: float | None,
    approve_over_budget: bool = False,
) -> None:
    if isinstance(projection, dict):
        usd = float(projection.get("projected_usd", 0.0))
        desc = f"{projection.get('mode', 'pipeline')}, {projection.get('service_tier', 'standard')}"
    else:
        usd = projection.projected_usd
        desc = f"{projection.model}, {projection.service_tier}"

    if max_usd is not None and usd > max_usd and not approve_over_budget:
        raise OmniOpsError(
            f"Projected cost ${usd:.2f} ({desc}) exceeds --max-usd ${max_usd:.2f}; "
            "switch to Flash/Flex or pass --approve-over-budget",
            EXIT_PREFLIGHT,
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Project pilot or multi-stage pipeline token usage to USD cost.")
    parser.add_argument("--pilot-metrics", default="", help="JSON file containing usage dict (single-stage mode)")
    parser.add_argument("--pilot-items", type=int, default=0, help="Number of pilot items processed")
    parser.add_argument("--corpus-items", type=int, default=0, help="Total target corpus items")
    parser.add_argument("--cached-items", type=int, default=0, help="Already-cached items credited before scaling")
    parser.add_argument("--model", default="gemini-3.8-flash", help="Target model ID for single-stage mode")
    parser.add_argument("--service-tier", choices=sorted(TIER_MULTIPLIER), default="standard")
    parser.add_argument("--batch-api", action="store_true", help="Fail closed until real Batch API transport exists")
    parser.add_argument("--as-of", default="", help="Effective pricing date YYYY-MM-DD (default: today)")
    parser.add_argument("--pricing-table", default="", help="Optional JSON/YAML pricing override")
    parser.add_argument("--max-usd", type=float, default=None, help="Fail closed if projected USD exceeds cap")
    parser.add_argument("--approve-over-budget", action="store_true")
    parser.add_argument("--out", default="", help="Optional path to write cost_estimate.json")

    # Multi-stage flags
    parser.add_argument("--l2-units", type=int, default=-1, help="Multi-stage mode: total Layer 2 units")
    parser.add_argument("--rel-pairs", type=int, default=0)
    parser.add_argument("--l3-docs", type=int, default=0)
    parser.add_argument("--l3-dedupe-items", type=int, default=-1)
    parser.add_argument("--l2-cached", type=int, default=0)
    parser.add_argument("--rel-cached", type=int, default=0)
    parser.add_argument("--l3-cached", type=int, default=0)
    parser.add_argument("--l3-dedupe-cached", type=int, default=0)
    parser.add_argument("--l2-model", default="gemini-3.8-flash")
    parser.add_argument("--rel-model", default="gemini-3.8-flash")
    parser.add_argument("--l3-model", default="gemini-3.8-flash")
    parser.add_argument("--l3-dedupe-model", default="gemini-3.5-flash-lite")
    parser.add_argument("--dedupe-min-cosine", type=float, default=0.70)
    args = parser.parse_args(argv)

    try:
        reject_unimplemented_batch_api(args.batch_api)
        as_of_date = date.fromisoformat(args.as_of) if args.as_of else None
        table = load_yaml_or_json(Path(args.pricing_table)) if args.pricing_table else None

        if args.l2_units >= 0:
            payload = estimate_pipeline_cost(
                l2_units=args.l2_units,
                rel_pairs=args.rel_pairs,
                l3_docs=args.l3_docs,
                l3_dedupe_items=None if args.l3_dedupe_items < 0 else args.l3_dedupe_items,
                l2_model=args.l2_model,
                rel_model=args.rel_model,
                l3_model=args.l3_model,
                l3_dedupe_model=args.l3_dedupe_model,
                service_tier=args.service_tier,
                batch_api=args.batch_api,
                dedupe_min_cosine=args.dedupe_min_cosine,
                l2_cached=args.l2_cached,
                rel_cached=args.rel_cached,
                l3_cached=args.l3_cached,
                l3_dedupe_cached=args.l3_dedupe_cached,
                as_of=as_of_date,
                pricing_table=table,
            )
            enforce_cost_gate(payload, max_usd=args.max_usd, approve_over_budget=args.approve_over_budget)
        else:
            if not args.pilot_metrics or args.pilot_items <= 0:
                raise OmniOpsError(
                    "Pass either --pilot-metrics + --pilot-items + --corpus-items or multi-stage --l2-units",
                    EXIT_PREFLIGHT,
                )
            metrics_doc = load_yaml_or_json(Path(args.pilot_metrics))
            raw_usage = metrics_doc.get("usage")
            usage: dict[str, Any] = raw_usage if isinstance(raw_usage, dict) else metrics_doc
            proj = project_cost(
                pilot_usage=usage,
                pilot_items=args.pilot_items,
                corpus_items=args.corpus_items,
                cached_items=args.cached_items,
                model=args.model,
                service_tier=args.service_tier,
                batch_api=args.batch_api,
                as_of=as_of_date,
                pricing_table=table,
            )
            enforce_cost_gate(proj, max_usd=args.max_usd, approve_over_budget=args.approve_over_budget)
            payload = {
                "status": "PASS",
                "model": proj.model,
                "service_tier": proj.service_tier,
                "rate_source": proj.rate_source,
                "pricing_effective_date": proj.pricing_effective_date,
                "pilot_items": proj.pilot_items,
                "corpus_items": proj.corpus_items,
                "cached_items": proj.cached_items,
                "billable_items": proj.billable_items,
                "scale_factor": proj.scale_factor,
                "projected_tokens": {
                    "input": proj.projected_input_tokens,
                    "output": proj.projected_output_tokens,
                    "thought": proj.projected_thought_tokens,
                },
                "projected_usd": proj.projected_usd,
                "tier1_min_minutes_at_10usd_per_10m": proj.tier1_min_minutes,
                "alternatives": proj.alternatives,
            }

        if args.out:
            atomic_write_json(Path(args.out), payload)
        print(json.dumps(payload, indent=2))
        return 0
    except NotImplementedError as exc:
        print(json.dumps({"status": "FAIL", "error": str(exc)}, indent=2))
        return EXIT_PREFLIGHT
    except OmniOpsError as exc:
        print(json.dumps({"status": "FAIL", "error": exc.detail}, indent=2))
        return exc.exit_code


if __name__ == "__main__":
    sys.exit(main())
