"""Synthetic fail-closed negative gate tests proving verify_stream exits nonzero on every broken invariant."""

from __future__ import annotations

import copy
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

from omnigraph_ops.errors import EXIT_MANIFEST, EXIT_VERIFY
from omnigraph_ops.manifest_check import validate_manifest_and_coverage
from omnigraph_ops.verify_stream import parse_quote_rule, verify_graph_stream

GATE_SCHEMA = """
node SourceItem {
    slug: String @key
    title: String
}
node Span {
    slug: String @key
    ordinal: I32
    text: String @index
    embedding: Vector(4)? @embed("text") @index
    @range(ordinal, 1..1000)
}
node Claim {
    slug: String @key
    kind: enum(fact, decision)
    statement: String
    quote: String?
    embedding: Vector(4)? @embed("statement") @index
    @check(slug, "^[a-z0-9:-]+$")
}
edge SpanOf: Span -> SourceItem @card(1..1) { @key(@src, @dst) }
edge DerivedFrom: Claim -> Span @card(1..) { @key(@src, @dst) }
"""


def _valid_export_rows() -> list[dict[str, Any]]:
    return [
        {"type": "SourceItem", "data": {"slug": "src-1", "title": "Clean Source"}},
        {
            "type": "Span",
            "data": {
                "slug": "src-1:s001",
                "ordinal": 1,
                "text": "Deterministic schemas prevent agent drift.",
                "embedding": [0.5, 0.5, 0.5, 0.5],
            },
        },
        {
            "type": "Claim",
            "data": {
                "slug": "src-1:s001:v1:11112222",
                "kind": "fact",
                "statement": "Deterministic schemas prevent agent drift.",
                "quote": "Deterministic schemas prevent agent drift.",
                "embedding": [0.5, 0.5, 0.5, 0.5],
            },
        },
        {"edge": "SpanOf", "from": "src-1:s001", "to": "src-1", "data": {}},
        {"edge": "DerivedFrom", "from": "src-1:s001:v1:11112222", "to": "src-1:s001", "data": {}},
    ]


def test_verify_stream_positive_idempotent_and_synthetic_negatives(tmp_path: Path) -> None:
    schema_p = tmp_path / "schema.pg"
    schema_p.write_text(GATE_SCHEMA, encoding="utf-8")
    aliases_p = tmp_path / "aliases.json"
    aliases_p.write_text(
        json.dumps({"types": {"Claim": [{"canonical_slug": "src-1:s001:v1:11112222", "forbidden_duplicate_slugs": ["forbidden-alias-slug"]}]}}),
        encoding="utf-8",
    )

    qrules = [parse_quote_rule("Claim.quote:DerivedFrom->Span.text")]
    snap_p = tmp_path / "snapshot.json"

    def run_rows(name: str, rows: list[dict[str, Any]], *, prev: Path | None = None, snap_out: Path | None = None) -> dict[str, Any]:
        exp_p = tmp_path / f"{name}.jsonl"
        exp_p.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
        return verify_graph_stream(
            schema_path=schema_p,
            export_jsonl=exp_p,
            skip_queries=True,
            enable_default_hygiene=True,
            quote_rules=qrules,
            forbidden_aliases_path=aliases_p,
            prev_snapshot_json=prev,
            snapshot_out=snap_out,
        )

    base = _valid_export_rows()
    pos = run_rows("pos", base, snap_out=snap_p)
    assert pos["status"] == "PASS"

    rerun = run_rows("rerun", base, prev=snap_p)
    assert rerun["status"] == "PASS"

    def mut_bad_dim(rows: list[dict[str, Any]]) -> None:
        rows[1]["data"]["embedding"] = [1.0, 0.0]

    def mut_bad_norm(rows: list[dict[str, Any]]) -> None:
        rows[1]["data"]["embedding"] = [0.25, 0.25, 0.25, 0.25]

    def mut_nan_vec(rows: list[dict[str, Any]]) -> None:
        rows[1]["data"]["embedding"] = [float("nan"), 0.0, 0.0, 1.0]

    def mut_bad_quote(rows: list[dict[str, Any]]) -> None:
        rows[2]["data"]["quote"] = "Paraphrased words not in span."

    def mut_hygiene_leak(rows: list[dict[str, Any]]) -> None:
        rows[2]["data"]["statement"] = "Reach private.user@example.com for details."

    def mut_range_violation(rows: list[dict[str, Any]]) -> None:
        rows[1]["data"]["ordinal"] = 0

    def mut_check_violation(rows: list[dict[str, Any]]) -> None:
        rows[2]["data"]["slug"] = "UPPERCASE_BAD"

    def mut_missing_required(rows: list[dict[str, Any]]) -> None:
        del rows[0]["data"]["title"]

    def mut_forbidden_alias(rows: list[dict[str, Any]]) -> None:
        rows.append({
            "type": "Claim",
            "data": {
                "slug": "forbidden-alias-slug",
                "kind": "fact",
                "statement": "Duplicate alias.",
                "embedding": [0.5, 0.5, 0.5, 0.5],
            },
        })

    def mut_custom_hook(rows: list[dict[str, Any]]) -> None:
        pass

    cases: list[tuple[str, Callable[[list[dict[str, Any]]], None], str]] = [
        ("bad_dim", mut_bad_dim, "invalid vector dim=2 expected=4"),
        ("bad_norm", mut_bad_norm, "abnormal L2 norm=0.5000"),
        ("nan_vec", mut_nan_vec, "invalid vector"),
        ("bad_quote", mut_bad_quote, "Non-verbatim quotes"),
        ("hygiene_leak", mut_hygiene_leak, "Hygiene leaks"),
        ("range_violation", mut_range_violation, "< @range min"),
        ("check_violation", mut_check_violation, "failed @check"),
        ("missing_required", mut_missing_required, "SourceItem.title is required"),
        ("forbidden_alias", mut_forbidden_alias, "Forbidden duplicate alias slugs minted"),
    ]

    for cname, mutator, expected_substr in cases:
        mutated = copy.deepcopy(base)
        mutator(mutated)
        rep = run_rows(cname, mutated)
        assert rep["status"] == "FAIL", f"{cname} unexpectedly passed"
        assert expected_substr in "\n".join(rep["failures"]), f"{cname} missing {expected_substr!r}: {rep['failures']}"

    # R8 drift detection
    drifted = copy.deepcopy(base)
    drifted.append({"type": "SourceItem", "data": {"slug": "src-2", "title": "Extra"}})
    drift_rep = run_rows("drift", drifted, prev=snap_p)
    assert drift_rep["status"] == "FAIL"
    assert "R8: node_counts drifted" in "\n".join(drift_rep["failures"])

    # Custom hook exit check via CLI
    custom_mod = tmp_path / "custom_rule.py"
    custom_mod.write_text('def check(ctx):\n    return ["CustomGate: synthetic rule failed"]\n', encoding="utf-8")
    exp_p = tmp_path / "pos.jsonl"
    custom_rep = verify_graph_stream(
        schema_path=schema_p,
        export_jsonl=exp_p,
        skip_queries=True,
        custom_checks_path=custom_mod,
    )
    assert custom_rep["status"] == "FAIL"
    assert "CustomGate: synthetic rule failed" in custom_rep["failures"]
    _ = mut_custom_hook


def test_manifest_check_negative_cases(tmp_path: Path) -> None:
    man = tmp_path / "manifest.jsonl"
    cov = tmp_path / "coverage.json"
    docs = [
        {
            "slug": f"d-{i}",
            "title": f"Doc {i}",
            "source_system": "git",
            "source_native_id": f"id-{i}",
            "content_sha256": f"{i:064x}",
            "archive_path": f"sources/d-{i}.md",
            "ingest_batch_id": "b1",
            "ingest_date": "2026-11-30",
            "original_date": "2026-05-04" if i < 4 else f"2026-06-{i:02d}",
            "original_date_source": "git_commit",
            "date_last_active": "2026-05-04" if i < 4 else f"2026-06-{i:02d}",
            "resolution": "new",
        }
        for i in range(20)
    ]
    man.write_text("\n".join(json.dumps(r) for r in docs) + "\n", encoding="utf-8")
    cov.write_text(
        json.dumps({"sources": {"git": {"seen": 20, "accepted": 19, "rejected": 0, "already_present": 0, "failed": 0}}}),
        encoding="utf-8",
    )
    rep = validate_manifest_and_coverage(manifest_path=man, coverage_path=cov)
    assert rep["status"] == "FAIL"
    joined = "\n".join(rep["failures"])
    assert "seen=20 != sum=19" in joined
    assert "Manifest date spike" in joined
    _ = EXIT_MANIFEST, EXIT_VERIFY
