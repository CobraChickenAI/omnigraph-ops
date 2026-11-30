"""Mandatory pilot-to-corpus token and USD cost projection gate."""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from omnigraph_ops.config_io import load_yaml_or_json
from omnigraph_ops.errors import EXIT_PREFLIGHT, OmniOpsError

# Published USD rates per 1M tokens (thinking tokens bill at output_per_1m).
# Models without a separately published rate fall back to a declared proxy and flag rate_source="proxy".
DEFAULT_PRICING: dict[str, dict[str, Any]] = {
    "gemini-embedding-2": {"input_per_1m": 0.20, "output_per_1m": 0.0, "rate_source": "published"},
    "gemini-3.5-flash-lite": {"input_per_1m": 0.30, "output_per_1m": 2.50, "rate_source": "published"},
    "gemini-3.8-flash": {"input_per_1m": 0.75, "output_per_1m": 3.75, "rate_source": "published_intro"},
    "gemini-4-argon": {"input_per_1m": 2.00, "output_per_1m": 10.00, "rate_source": "published"},
    "gemini-4-hydrogen": {"input_per_1m": 2.00, "output_per_1m": 10.00, "rate_source": "proxy:gemini-4-argon"},
}

TIER_MULTIPLIER = {
    "standard": 1.0,
    "flex": 0.5,
    "batch": 0.5,
}


@dataclass(frozen=True)
class CostProjection:
    model: str
    service_tier: str
    rate_source: str
    pilot_items: int
    corpus_items: int
    scale_factor: float
    projected_input_tokens: int
    projected_output_tokens: int
    projected_thought_tokens: int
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
    pricing_table: dict[str, dict[str, Any]] | None = None,
    tier1_spend_cap_per_10m_usd: float = 10.0,
) -> CostProjection:
    if pilot_items <= 0 or corpus_items < 0:
        raise OmniOpsError("pilot_items must be > 0 and corpus_items >= 0", EXIT_PREFLIGHT)
    if service_tier not in TIER_MULTIPLIER:
        raise OmniOpsError(
            f"Unsupported service_tier={service_tier!r}; expected one of {sorted(TIER_MULTIPLIER)}",
            EXIT_PREFLIGHT,
        )

    table = pricing_table or DEFAULT_PRICING
    if model not in table:
        raise OmniOpsError(
            f"Model {model!r} missing from pricing table; pass --pricing-table JSON with explicit rates",
            EXIT_PREFLIGHT,
        )

    rate = table[model]
    scale = corpus_items / pilot_items
    p_in = int(round(int(pilot_usage.get("input_tokens", 0)) * scale))
    p_out = int(round(int(pilot_usage.get("output_tokens", 0)) * scale))
    p_tht = int(round(int(pilot_usage.get("thought_tokens", 0)) * scale))

    def calc_usd(m_rate: dict[str, Any], tier_name: str) -> float:
        mult = TIER_MULTIPLIER[tier_name]
        raw = ((p_in / 1_000_000.0) * float(m_rate["input_per_1m"])) + (
            ((p_out + p_tht) / 1_000_000.0) * float(m_rate["output_per_1m"])
        )
        return round(raw * mult, 4)

    projected_usd = calc_usd(rate, service_tier)
    tier1_min_minutes = round((projected_usd / max(0.01, tier1_spend_cap_per_10m_usd)) * 10.0, 2)

    alts: dict[str, dict[str, Any]] = {}
    for alt_model, alt_rate in table.items():
        if alt_model == "gemini-embedding-2":
            continue
        alts[alt_model] = {
            "standard_usd": calc_usd(alt_rate, "standard"),
            "flex_or_batch_usd": calc_usd(alt_rate, "flex"),
            "rate_source": alt_rate.get("rate_source", "custom"),
        }

    return CostProjection(
        model=model,
        service_tier=service_tier,
        rate_source=str(rate.get("rate_source", "custom")),
        pilot_items=pilot_items,
        corpus_items=corpus_items,
        scale_factor=round(scale, 4),
        projected_input_tokens=p_in,
        projected_output_tokens=p_out,
        projected_thought_tokens=p_tht,
        projected_usd=projected_usd,
        tier1_min_minutes=tier1_min_minutes,
        alternatives=alts,
    )


def enforce_cost_gate(
    projection: CostProjection,
    *,
    max_usd: float | None,
    approve_over_budget: bool = False,
) -> None:
    if max_usd is not None and projection.projected_usd > max_usd and not approve_over_budget:
        raise OmniOpsError(
            f"Projected cost ${projection.projected_usd:.2f} ({projection.model}, {projection.service_tier}) "
            f"exceeds --max-usd ${max_usd:.2f}; switch to Flash/Flex/Batch or pass --approve-over-budget",
            EXIT_PREFLIGHT,
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Project pilot token usage to full-corpus USD cost.")
    parser.add_argument("--pilot-metrics", required=True, help="JSON file containing usage dict")
    parser.add_argument("--pilot-items", type=int, required=True, help="Number of pilot items processed")
    parser.add_argument("--corpus-items", type=int, required=True, help="Total target corpus items")
    parser.add_argument("--model", required=True, help="Target model ID")
    parser.add_argument("--service-tier", choices=sorted(TIER_MULTIPLIER), default="standard")
    parser.add_argument("--pricing-table", default="", help="Optional JSON/YAML pricing override")
    parser.add_argument("--max-usd", type=float, default=None, help="Fail closed if projected USD exceeds cap")
    parser.add_argument("--approve-over-budget", action="store_true")
    args = parser.parse_args(argv)

    try:
        metrics_doc = load_yaml_or_json(Path(args.pilot_metrics))
        raw_usage = metrics_doc.get("usage")
        usage: dict[str, Any] = raw_usage if isinstance(raw_usage, dict) else metrics_doc
        table = load_yaml_or_json(Path(args.pricing_table)) if args.pricing_table else None
        proj = project_cost(
            pilot_usage=usage,
            pilot_items=args.pilot_items,
            corpus_items=args.corpus_items,
            model=args.model,
            service_tier=args.service_tier,
            pricing_table=table,
        )
        enforce_cost_gate(proj, max_usd=args.max_usd, approve_over_budget=args.approve_over_budget)
        payload = {
            "status": "PASS",
            "model": proj.model,
            "service_tier": proj.service_tier,
            "rate_source": proj.rate_source,
            "pilot_items": proj.pilot_items,
            "corpus_items": proj.corpus_items,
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
        print(json.dumps(payload, indent=2))
        return 0
    except OmniOpsError as exc:
        print(json.dumps({"status": "FAIL", "error": exc.detail}, indent=2))
        return exc.exit_code


if __name__ == "__main__":
    sys.exit(main())
