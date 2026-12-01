"""Unit tests for RateLimitGate, cost_estimator, embed_runner, extract_schema, wave_dedupe, batch_loader, and manifest_check."""

from __future__ import annotations

import json
import math
import subprocess
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from omnigraph_ops.batch_loader import load_jsonl_with_schema, plan_batches
from omnigraph_ops.cli_bridge import cluster_apply
from omnigraph_ops.cost_estimator import (
    enforce_cost_gate,
    estimate_pipeline_cost,
    project_cost,
    resolve_model_rates,
)
from omnigraph_ops.cost_estimator import (
    main as cost_main,
)
from omnigraph_ops.embed_runner import run_embed_parallel
from omnigraph_ops.errors import EXIT_PREFLIGHT, OmniOpsError
from omnigraph_ops.extract_schema import run_schema_extraction, validate_verbatim_quote
from omnigraph_ops.manifest_check import (
    classify_against_catalog,
    detect_third_party_copyright_header,
    load_existing_catalog,
    load_third_party_overrides,
    normalize_doc_stem,
    validate_manifest_and_coverage,
)
from omnigraph_ops.pairwise import pairwise_cosine_candidates, run_citation_screening
from omnigraph_ops.preflight import check_server_auth
from omnigraph_ops.rate_limit import RateLimitGate, parse_retry_hint_seconds
from omnigraph_ops.schema_ir import parse_pg_schema
from omnigraph_ops.wave_dedupe import is_obviously_distinct_pair, run_wave_dedupe

TEST_SCHEMA = """
node Doc {
    slug: String @key
    title: String
}
node Span {
    slug: String @key
    text: String @index
    embedding: Vector(4)? @embed("text") @index
}
node Concept {
    slug: String @key
    name: String @index
    definition: String @index
    search_text: String @index
    aliases: [String]?
    date_first_seen: Date?
    date_last_active: Date?
    embedding: Vector(4)? @embed("search_text") @index
}
node Artifact {
    slug: String @key
    title: String @index
}
edge SpanOf: Span -> Doc @card(1..1) {
    @key(@src, @dst)
}
edge ConceptGroundedIn: Concept -> Span @card(1..) {
    @key(@src, @dst)
}
edge ArtifactFromDoc: Artifact -> Doc @card(1..) {
    @key(@src, @dst)
}
edge ConceptRelation: Concept -> Concept {
    relation: enum(depends_on, contrasts_with, related, other)
    @key(@src, @dst, relation)
}
"""


def test_rate_limit_gate_hint_and_shared_cooldown() -> None:
    now = [100.0]
    sleeps: list[float] = []

    def fake_clock() -> float:
        return now[0]

    def fake_sleep(sec: float) -> None:
        sleeps.append(sec)
        now[0] += sec

    assert parse_retry_hint_seconds("Please retry in 14.5s", "12") == 14.5
    gate = RateLimitGate(
        min_interval_s=0.5,
        clock=fake_clock,
        sleep_fn=fake_sleep,
        jitter_fn=lambda a, b: 1.0,
    )
    pause = gate.record_throttle(status_code=429, detail="You exceeded your spend-based rate limit; retry in 28s")
    assert pause >= 28.0
    gate.wait_turn()
    assert sum(sleeps) >= 28.0
    tel = gate.telemetry()
    assert tel.spend_429s == 1 and tel.cooldown_events == 1


def test_cost_estimator_projection_and_fail_closed_gate(tmp_path: Path) -> None:
    proj = project_cost(
        pilot_usage={"input_tokens": 100_000, "output_tokens": 20_000, "thought_tokens": 30_000},
        pilot_items=10,
        corpus_items=1000,
        model="gemini-4-hydrogen",
        service_tier="standard",
        as_of=date(2026, 12, 1),
    )
    # 10M input * $1.50 + 5M (output+thought) * $7.50 = $52.50
    assert proj.projected_usd == 52.5
    assert proj.alternatives["gemini-3.8-flash"]["flex_usd"] < 15.0

    # Date-aware pricing rollover for gemini-3.8-flash
    assert resolve_model_rates("gemini-3.8-flash", as_of=date(2026, 12, 31)) == (0.75, 3.75, "published_intro")
    assert resolve_model_rates("gemini-3.8-flash", as_of=date(2027, 1, 1)) == (1.50, 7.50, "published")

    # Warm cache crediting reduces billable items accurately
    proj_warm = project_cost(
        pilot_usage={"input_tokens": 100_000, "output_tokens": 20_000, "thought_tokens": 30_000},
        pilot_items=10,
        corpus_items=1000,
        cached_items=900,
        model="gemini-4-hydrogen",
    )
    assert proj_warm.billable_items == 100
    assert proj_warm.projected_usd == pytest.approx(5.25)

    # --batch-api / service_tier="batch" must fail closed (NotImplementedError + CLI exit 2)
    with pytest.raises(NotImplementedError):
        project_cost(
            pilot_usage={"input_tokens": 1000, "output_tokens": 500},
            pilot_items=1,
            corpus_items=10,
            model="gemini-3.8-flash",
            batch_api=True,
        )
    with pytest.raises(NotImplementedError):
        project_cost(
            pilot_usage={"input_tokens": 1000, "output_tokens": 500},
            pilot_items=1,
            corpus_items=10,
            model="gemini-3.8-flash",
            service_tier="batch",
        )
    assert cost_main(["--batch-api", "--l2-units", "100"]) == EXIT_PREFLIGHT

    # Multi-stage split model routing + cost_estimate.json output
    est_p = tmp_path / "cost_estimate.json"
    rc = cost_main([
        "--l2-units", "100",
        "--l2-cached", "80",
        "--rel-pairs", "50",
        "--l3-docs", "10",
        "--l3-dedupe-items", "40",
        "--l2-model", "gemini-3.8-flash",
        "--l3-dedupe-model", "gemini-3.5-flash-lite",
        "--dedupe-min-cosine", "0.75",
        "--as-of", "2026-12-01",
        "--out", str(est_p),
    ])
    assert rc == 0
    est = json.loads(est_p.read_text(encoding="utf-8"))
    assert est["stages"]["l2_extraction"]["uncached_units"] == 20
    assert est["stages"]["l3_dedupe"]["model"] == "gemini-3.5-flash-lite"
    assert est["dedupe_min_cosine"] == 0.75
    _ = estimate_pipeline_cost

    with pytest.raises(OmniOpsError, match="exceeds --max-usd"):
        enforce_cost_gate(proj, max_usd=25.0, approve_over_budget=False)
    enforce_cost_gate(proj, max_usd=25.0, approve_over_budget=True)


def test_embed_parallel_sharded_cache_and_validation(tmp_path: Path) -> None:
    schema_p = tmp_path / "schema.pg"
    schema_p.write_text(TEST_SCHEMA, encoding="utf-8")
    spec_p = tmp_path / "spec.json"
    spec_p.write_text(json.dumps(parse_pg_schema(schema_p).embed_spec(["Span"])), encoding="utf-8")

    in_p = tmp_path / "spans.jsonl"
    out_p = tmp_path / "spans_emb.jsonl"
    rows = [{"type": "Span", "data": {"slug": f"s-{i}", "text": f"text {i}"}} for i in range(5)]
    in_p.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")

    calls = 0

    def mock_runner(cmd: list[str], env: dict[str, str]) -> subprocess.CompletedProcess[str]:
        nonlocal calls
        calls += 1
        in_file = Path(cmd[cmd.index("--input") + 1])
        out_file = Path(cmd[cmd.index("--output") + 1])
        if calls == 1:
            return subprocess.CompletedProcess(cmd, 1, "", "429 quota retry in 0.01s")
        out_lines = []
        for ln in in_file.read_text(encoding="utf-8").splitlines():
            obj = json.loads(ln)
            obj["data"]["embedding"] = [0.5, 0.5, 0.5, 0.5]
            out_lines.append(json.dumps(obj))
        out_file.write_text("\n".join(out_lines) + "\n", encoding="utf-8")
        return subprocess.CompletedProcess(cmd, 0, '{"ok": true}', "")

    gate = RateLimitGate(spend_base_s=0.01, quota_base_s=0.01, flex_503_base_s=0.01, jitter_fn=lambda a, b: 0.0, sleep_fn=lambda _: None)
    rep1 = run_embed_parallel(
        input_path=in_p,
        output_path=out_p,
        spec_path=spec_p,
        cache_dir=tmp_path / "cache",
        shard_size=2,
        workers=2,
        runner=mock_runner,
        gate=gate,
    )
    assert rep1["output_rows"] == 5
    assert rep1["shards"] == 3
    calls_after_run1 = calls

    # Rerun must hit verified shard cache with 0 new calls
    rep2 = run_embed_parallel(
        input_path=in_p,
        output_path=out_p,
        spec_path=spec_p,
        cache_dir=tmp_path / "cache",
        shard_size=2,
        workers=2,
        runner=mock_runner,
        gate=gate,
    )
    assert rep2["cached_shards"] == 3
    assert calls == calls_after_run1


def test_extract_schema_mock_and_quote_validation(tmp_path: Path) -> None:
    schema_p = tmp_path / "schema.pg"
    schema_p.write_text(
        """
        node Span { slug: String @key text: String }
        node Claim {
            slug: String @key
            kind: enum(fact, decision)
            statement: String
            quote: String?
            extracted_by: String
        }
        edge DerivedFrom: Claim -> Span @card(1..) { @key(@src, @dst) }
        """,
        encoding="utf-8",
    )
    assert validate_verbatim_quote('"exact words"', "Contains exact words inside text.") == "exact words"
    assert validate_verbatim_quote("paraphrased words", "Contains exact words inside text.") is None

    in_p = tmp_path / "spans.jsonl"
    in_p.write_text(
        json.dumps({"type": "Span", "data": {"slug": "doc-1:s001", "text": "Schema contracts enforce identity on every write. Branches keep main isolated."}}) + "\n",
        encoding="utf-8",
    )
    res1 = run_schema_extraction(
        schema_path=schema_p,
        node_type="Claim",
        input_jsonl=in_p,
        out_dir=tmp_path / "out",
        cache_dir=tmp_path / "cache",
        parent_edge="DerivedFrom",
        mock_llm=True,
    )
    assert res1["nodes_emitted"] == 2
    assert res1["edges_emitted"] == 2
    assert res1["quotes_kept_verbatim"] == 2

    res2 = run_schema_extraction(
        schema_path=schema_p,
        node_type="Claim",
        input_jsonl=in_p,
        out_dir=tmp_path / "out2",
        cache_dir=tmp_path / "cache",
        parent_edge="DerivedFrom",
        mock_llm=True,
    )
    assert res2["cache_hits"] == 1


def test_wave_dedupe_batched_union_find_and_main_anchoring(tmp_path: Path) -> None:
    schema_p = tmp_path / "schema.pg"
    schema_p.write_text(TEST_SCHEMA, encoding="utf-8")

    def vec(angle: float) -> list[float]:
        return [round(math.cos(angle), 6), round(math.sin(angle), 6), 0.0, 0.0]

    main_p = tmp_path / "main.jsonl"
    main_p.write_text(
        json.dumps({
            "type": "Concept",
            "data": {
                "slug": "branch-isolation",
                "name": "Branch Isolation",
                "definition": "Isolate writes onto feature branches.",
                "search_text": "Branch Isolation: Isolate writes onto feature branches.",
                "date_first_seen": "2026-05-01",
                "date_last_active": "2026-05-01",
                "embedding": vec(0.0),
            },
        }) + "\n",
        encoding="utf-8",
    )

    cands_p = tmp_path / "cands.jsonl"
    cands = [
        {
            "type": "Concept",
            "data": {
                "slug": "feature-branch-isolation",
                "name": "Feature Branch Isolation",
                "definition": "Isolate writes onto feature branches.",
                "search_text": "Feature Branch Isolation: Isolate writes onto feature branches.",
                "date_first_seen": "2026-06-15",
                "date_last_active": "2026-06-15",
                "embedding": vec(0.05),  # cos ~0.9987 against main
            },
        },
        {
            "type": "Concept",
            "data": {
                "slug": "schema-contracts",
                "name": "Schema Contracts",
                "definition": "Typed schema constraints prevent drift.",
                "search_text": "Schema Contracts: Typed schema constraints prevent drift.",
                "embedding": vec(1.5),
            },
        },
        {
            "type": "Concept",
            "data": {
                "slug": "typed-schema-contracts",
                "name": "Typed Schema Contracts",
                "definition": "Typed schema constraints prevent drift.",
                "search_text": "Typed Schema Contracts: Typed schema constraints prevent drift.",
                "embedding": vec(1.52),  # merges intra-wave onto schema-contracts in batched Pass 2/3
            },
        },
    ]
    cands_p.write_text("\n".join(json.dumps(c) for c in cands) + "\n", encoding="utf-8")

    edges_p = tmp_path / "edges.jsonl"
    edges = [
        {"edge": "ConceptGroundedIn", "from": "feature-branch-isolation", "to": "span-1", "data": {}},
        {"edge": "ConceptRelation", "from": "schema-contracts", "to": "branch-isolation", "data": {"relation": "depends_on"}},
        {"edge": "ConceptRelation", "from": "schema-contracts", "to": "branch-isolation", "data": {"relation": "contrasts_with"}},
        {"edge": "ConceptRelation", "from": "schema-contracts", "to": "branch-isolation", "data": {"relation": "depends_on"}},
    ]
    edges_p.write_text("\n".join(json.dumps(e) for e in edges) + "\n", encoding="utf-8")

    rep = run_wave_dedupe(
        schema_path=schema_p,
        candidates_jsonl=cands_p,
        edges_jsonl=edges_p,
        main_export_jsonl=main_p,
        out_dir=tmp_path / "out",
        cache_dir=tmp_path / "cache",
        wave_size=10,
        adjudicate_batch_size=20,
        mock_llm=True,
    )
    assert rep["seeded_from_main"] == 1
    assert rep["stats"]["semantic_merges"] == 2
    assert rep["stats"]["adjudication_api_calls"] <= 2  # batched, never 1-item serial

    emitted_nodes = {
        json.loads(ln)["data"]["slug"]: json.loads(ln)["data"]
        for ln in (tmp_path / "out" / "nodes.jsonl").read_text(encoding="utf-8").splitlines()
        if ln.strip()
    }
    assert set(emitted_nodes) == {"branch-isolation", "schema-contracts"}
    assert emitted_nodes["branch-isolation"]["date_last_active"] == "2026-06-15"

    emitted_edges = [
        json.loads(ln)
        for ln in (tmp_path / "out" / "edges.jsonl").read_text(encoding="utf-8").splitlines()
        if ln.strip()
    ]
    # 1 remapped grounding edge + 2 distinct relation edges (depends_on vs contrasts_with; duplicate depends_on dropped)
    assert len(emitted_edges) == 3
    assert any(e["edge"] == "ConceptGroundedIn" and e["from"] == "branch-isolation" for e in emitted_edges)


def test_load_batches_cross_type_slug_collision(tmp_path: Path) -> None:
    schema_p = tmp_path / "schema.pg"
    schema_p.write_text(TEST_SCHEMA, encoding="utf-8")
    schema = parse_pg_schema(schema_p)

    mixed_p = tmp_path / "mixed.jsonl"
    rows = [
        {"type": "Concept", "data": {"slug": "shared-slug", "name": "C", "definition": "d", "search_text": "s"}},
        {"type": "Artifact", "data": {"slug": "shared-slug", "title": "A"}},
        {"edge": "ConceptGroundedIn", "from": "shared-slug", "to": "span-1", "data": {}},
        {"edge": "ArtifactFromDoc", "from": "shared-slug", "to": "doc-1", "data": {}},
    ]
    mixed_p.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")

    nodes, edges = load_jsonl_with_schema(mixed_p, schema)
    batches = plan_batches(nodes=nodes, edges=edges, batch_size=1)
    # Batch 1 has Concept:shared-slug + ConceptGroundedIn ONLY; Batch 2 has Artifact:shared-slug + ArtifactFromDoc ONLY
    assert len(batches) == 2
    assert "ConceptGroundedIn" in batches[0][1][1] and "ArtifactFromDoc" not in "".join(batches[0][1])
    assert "ArtifactFromDoc" in batches[1][1][1] and "ConceptGroundedIn" not in "".join(batches[1][1])


def test_manifest_and_catalog_classification(tmp_path: Path) -> None:
    man = tmp_path / "manifest.jsonl"
    cov = tmp_path / "coverage.json"
    rows = [
        {
            "slug": "doc-1",
            "title": "Doc 1",
            "source_system": "git",
            "source_native_id": "id-1",
            "content_sha256": "a" * 64,
            "archive_path": "sources/doc-1.md",
            "ingest_batch_id": "b1",
            "ingest_date": "2026-11-30",
            "original_date": "2026-11-20",
            "original_date_source": "git_commit",
            "date_last_active": "2026-11-20",
            "resolution": "new",
        }
    ]
    man.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
    cov.write_text(
        json.dumps({"sources": {"git": {"seen": 1, "accepted": 1, "rejected": 0, "already_present": 0, "failed": 0}}}),
        encoding="utf-8",
    )
    rep = validate_manifest_and_coverage(manifest_path=man, coverage_path=cov)
    assert rep["status"] == "PASS"

    cat = load_existing_catalog(man)
    assert classify_against_catalog("git", "id-1", "a" * 64, cat) == ("already_present", "doc-1")
    assert classify_against_catalog("git", "id-1", "b" * 64, cat) == ("updated", "doc-1")
    assert classify_against_catalog("s3", "id-2", "a" * 64, cat) == ("hash_alias", "doc-1")
    assert classify_against_catalog("s3", "id-3", "c" * 64, cat) == ("new", None)


def test_load_batches_backward_card_edge_byte_budget(tmp_path: Path) -> None:
    schema_p = tmp_path / "schema.pg"
    schema_p.write_text(TEST_SCHEMA, encoding="utf-8")
    schema = parse_pg_schema(schema_p)

    # Doc appears BEFORE Span; Span -> Doc is a backward @card(1..1) edge within the same file.
    doc_row = {"type": "Doc", "data": {"slug": "d1", "title": "Root Doc"}}
    span_row = {"type": "Span", "data": {"slug": "s1", "text": "Long span payload text"}}
    edge_row = {"edge": "SpanOf", "from": "s1", "to": "d1", "data": {}}
    inp = tmp_path / "backward.jsonl"
    inp.write_text("\n".join(json.dumps(r) for r in (doc_row, span_row, edge_row)) + "\n", encoding="utf-8")

    nodes, edges = load_jsonl_with_schema(inp, schema)
    exact_fit = sum(b for _, _, b in nodes) + edges[0][3]
    # Tight max_bytes just large enough for Doc alone OR Span+edge forces Doc into Batch 1 and Span+SpanOf together in Batch 2!
    batches = plan_batches(nodes=nodes, edges=edges, batch_size=10, max_bytes=len(nodes[1][1].encode("utf-8")) + edges[0][3])
    assert len(batches) == 2
    assert "SpanOf" in "".join(batches[1][1])
    assert exact_fit > 0


def test_embed_runner_incremental_prior_reuse(tmp_path: Path) -> None:
    schema_p = tmp_path / "schema.pg"
    schema_p.write_text(TEST_SCHEMA, encoding="utf-8")
    spec_p = tmp_path / "spec.json"
    spec_p.write_text(json.dumps(parse_pg_schema(schema_p).embed_spec(["Span"])), encoding="utf-8")

    prior_p = tmp_path / "prior_emb.jsonl"
    prior_rows = [
        {"type": "Span", "data": {"slug": "s-0", "text": "text 0", "embedding": [0.5, 0.5, 0.5, 0.5]}},
        {"type": "Span", "data": {"slug": "s-1", "text": "text 1", "embedding": [1.0, 0.0, 0.0, 0.0]}},
        {"type": "Span", "data": {"slug": "s-2", "text": "text 2", "embedding": [0.0, 1.0, 0.0, 0.0]}},
    ]
    prior_p.write_text("\n".join(json.dumps(r) for r in prior_rows) + "\n", encoding="utf-8")

    # Delete s-0 and append new s-3: shifted shard boundaries must NOT re-embed s-1 or s-2!
    in_p = tmp_path / "curr.jsonl"
    in_rows = [
        {"type": "Span", "data": {"slug": "s-1", "text": "text 1"}},
        {"type": "Span", "data": {"slug": "s-2", "text": "text 2"}},
        {"type": "Span", "data": {"slug": "s-3", "text": "brand new text"}},
    ]
    in_p.write_text("\n".join(json.dumps(r) for r in in_rows) + "\n", encoding="utf-8")

    embedded_slugs: list[str] = []

    def fake_runner(cmd: list[str], env: dict[str, str]) -> subprocess.CompletedProcess[str]:
        in_idx = cmd.index("--input") + 1
        out_idx = cmd.index("--output") + 1
        out_lines = []
        for ln in Path(cmd[in_idx]).read_text(encoding="utf-8").splitlines():
            row = json.loads(ln)
            embedded_slugs.append(row["data"]["slug"])
            row["data"]["embedding"] = [0.0, 0.0, 1.0, 0.0]
            out_lines.append(json.dumps(row))
        Path(cmd[out_idx]).write_text("\n".join(out_lines) + "\n", encoding="utf-8")
        return subprocess.CompletedProcess(cmd, 0, stdout='{"ok": true}\n', stderr="")

    out_p = tmp_path / "curr_emb.jsonl"
    rep = run_embed_parallel(
        input_path=in_p,
        output_path=out_p,
        spec_path=spec_p,
        cache_dir=tmp_path / "shards",
        shard_size=2,
        workers=2,
        prior_embeddings=[prior_p],
        runner=fake_runner,
    )
    assert rep["reused_rows"] == 2
    assert rep["embedded_rows"] == 1
    assert embedded_slugs == ["s-3"]
    assembled = [json.loads(ln) for ln in out_p.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert [r["data"]["slug"] for r in assembled] == ["s-1", "s-2", "s-3"]
    assert assembled[0]["data"]["embedding"] == [1.0, 0.0, 0.0, 0.0]


def test_wave_dedupe_item_cache_and_high_precision_review_queue(tmp_path: Path) -> None:
    schema_p = tmp_path / "schema.pg"
    schema_p.write_text(TEST_SCHEMA, encoding="utf-8")
    main_p = tmp_path / "main.jsonl"
    main_nodes = [
        {"type": "Concept", "data": {"slug": "engine-v1", "name": "Engine v1", "definition": "d", "search_text": "Engine v1 release", "embedding": [1.0, 0.0, 0.0, 0.0]}},
        {"type": "Concept", "data": {"slug": "scale-up-architecture", "name": "Scale Up", "definition": "d", "search_text": "Vertical scaling", "embedding": [0.0, 1.0, 0.0, 0.0]}},
        {"type": "Artifact", "data": {"slug": "spec-guide-plain-language", "name": "Guide", "title": "Guide Plain Language", "embedding": [0.0, 0.0, 1.0, 0.0]}},
        {"type": "Concept", "data": {"slug": "true-ambiguous-concept", "name": "True Ambiguous Concept", "definition": "d", "search_text": "True Ambiguous Concept", "embedding": [0.0, 0.0, 0.0, 1.0]}},
    ]
    main_p.write_text("\n".join(json.dumps(r) for r in main_nodes) + "\n", encoding="utf-8")

    # Near-identical embeddings (cos >= 0.96) but 3 are obvious siblings -> only 1 genuine review_queue hit!
    cands_p = tmp_path / "cands.jsonl"
    cands = [
        {"type": "Concept", "data": {"slug": "engine-v2", "name": "Engine v2", "definition": "d", "search_text": "Engine v2 release", "embedding": [0.99, 0.01, 0.0, 0.0]}},
        {"type": "Concept", "data": {"slug": "scale-out-architecture", "name": "Scale Out", "definition": "d", "search_text": "Horizontal scaling", "embedding": [0.01, 0.99, 0.0, 0.0]}},
        {"type": "Artifact", "data": {"slug": "spec-guide-transcript", "title": "Guide Transcript", "embedding": [0.0, 0.01, 0.99, 0.0]}},
        {"type": "Concept", "data": {"slug": "genuinely-ambiguous-twin", "name": "Genuinely Ambiguous Twin", "definition": "d", "search_text": "Genuinely Ambiguous Twin", "embedding": [0.0, 0.0, 0.01, 0.99]}},
    ]
    cands_p.write_text("\n".join(json.dumps(r) for r in cands) + "\n", encoding="utf-8")
    # Provide embedding search fallback for Artifact by adding Artifact Vector if needed; wait TEST_SCHEMA Artifact has no embedding,
    # so Artifact candidate matches by Jaccard >= 0.35 or let's verify is_obviously_distinct_pair directly too!
    assert is_obviously_distinct_pair("Artifact", "doc-plain-language", "Guide", "doc-transcript", "Guide")

    adj_calls: list[list[str]] = []

    def all_create_new(batch: list[dict[str, Any]]) -> tuple[dict[str, dict[str, Any]], dict[str, int]]:
        adj_calls.append([it["proposed_slug"] for it in batch])
        return (
            {
                it["item_id"]: {
                    "item_id": it["item_id"],
                    "action": "create_new",
                    "target_slug": None,
                    "relation_type": None,
                    "reason": "Keep separate",
                }
                for it in batch
            },
            {"input_tokens": len(batch) * 10, "output_tokens": len(batch) * 5, "thought_tokens": 0},
        )

    cache_d = tmp_path / "cache"
    rep1 = run_wave_dedupe(
        schema_path=schema_p,
        candidates_jsonl=cands_p,
        main_export_jsonl=main_p,
        out_dir=tmp_path / "out1",
        cache_dir=cache_d,
        adjudicator=all_create_new,
    )
    rq1 = json.loads((tmp_path / "out1" / "review_queue.json").read_text(encoding="utf-8"))
    assert [r["proposed_slug"] for r in rq1] == ["genuinely-ambiguous-twin"]
    assert rep1["stats"]["review_queue_suppressed"] >= 2

    # Drop first item and rerun with shifted positions -> 100% per-item cache hits (0 adjudicator calls)!
    cands2_p = tmp_path / "cands2.jsonl"
    cands2_p.write_text("\n".join(json.dumps(r) for r in cands[1:]) + "\n", encoding="utf-8")
    calls_before = len(adj_calls)
    rep2 = run_wave_dedupe(
        schema_path=schema_p,
        candidates_jsonl=cands2_p,
        main_export_jsonl=main_p,
        out_dir=tmp_path / "out2",
        cache_dir=cache_d,
        adjudicator=all_create_new,
    )
    assert len(adj_calls) == calls_before
    assert rep2["stats"]["cache_item_hits"] >= 2


def test_pairwise_fast_path_and_truthful_citation_screening(tmp_path: Path) -> None:
    pool = [
        ("n1", [1.0, 0.0, 0.0, 0.0]),
        ("n2", [0.8, 0.6, 0.0, 0.0]),
        ("n3", [0.0, 0.0, 1.0, 0.0]),
    ]
    anchors = [("n1", [1.0, 0.0, 0.0, 0.0])]
    py_hits = pairwise_cosine_candidates(anchors, pool, min_cosine=0.79, force_python=True)
    np_hits = pairwise_cosine_candidates(anchors, pool, min_cosine=0.79, force_python=False)
    assert py_hits == np_hits == {"n1": [("n2", 0.8)]}

    claims_p = tmp_path / "claims.jsonl"
    refs_p = tmp_path / "refs.jsonl"
    claims_p.write_text(
        "\n".join([
            json.dumps({"type": "Claim", "data": {"slug": "c1", "statement": "As noted in Systems Thinking Guide by Acme Press, feedback loops govern stability."}}),
            json.dumps({"type": "Claim", "data": {"slug": "c2", "statement": "Generic database batching avoids 32 MiB failures."}}),
        ]) + "\n",
        encoding="utf-8",
    )
    refs_p.write_text(
        json.dumps({"type": "SourceItem", "data": {"slug": "ref-sys-thinking", "title": "Systems Thinking Guide [Acme Press].pdf"}}) + "\n",
        encoding="utf-8",
    )

    out_d = tmp_path / "cit_out"
    cache_d = tmp_path / "cit_cache"
    audit1 = run_citation_screening(
        claims_jsonl=claims_p,
        references_jsonl=refs_p,
        out_dir=out_d,
        cache_dir=cache_d,
        mock_llm=True,
    )
    assert audit1["citations"] == {
        "pairs_evaluated": 2,
        "candidates_screened": 1,
        "cached_hits": 0,
        "uncached_verified": 1,
        "found": 1,
    }
    audit2 = run_citation_screening(
        claims_jsonl=claims_p,
        references_jsonl=refs_p,
        out_dir=out_d,
        cache_dir=cache_d,
        mock_llm=True,
    )
    assert audit2["citations"]["cached_hits"] == 1
    assert audit2["citations"]["uncached_verified"] == 0


def test_third_party_stem_and_copyright_inbox_protection(tmp_path: Path) -> None:
    ov_p = tmp_path / "overrides.json"
    ov_p.write_text(
        json.dumps({
            "reclassify_third_party_ref": [{"archive_path": "docs/ExternalHandbook__1AbCdE.pdf"}],
            "reclassify_third_party_ref_stems": ["distributed-systems-primer"],
        }),
        encoding="utf-8",
    )
    tp_paths, tp_stems = load_third_party_overrides(ov_p)
    assert normalize_doc_stem("ExternalHandbook__1AbCdE.pdf") in tp_stems
    assert "distributed-systems-primer" in tp_stems

    hdr = detect_third_party_copyright_header("Copyright (c) 2025 External Publisher Inc. All rights reserved.")
    assert hdr is not None
    assert detect_third_party_copyright_header(
        "© 2025 MyOrg. All rights reserved.",
        own_markers=["MyOrg"],
    ) is None

    # Matching catalog third_party_ref by normalized stem reuses slug as already_present
    cat_p = tmp_path / "cat.jsonl"
    cat_p.write_text(
        json.dumps({
            "type": "SourceItem",
            "data": {
                "slug": "src-tp-handbook",
                "title": "External Handbook.pdf",
                "ownership": "third_party_ref",
                "source_system": "drive",
                "source_native_id": "orig-99",
                "content_sha256": "f" * 64,
                "archive_path": "docs/ExternalHandbook__1AbCdE.pdf",
            },
        }) + "\n",
        encoding="utf-8",
    )
    cat = load_existing_catalog(cat_p)
    res = classify_against_catalog(
        "drive",
        "inbox-copy-100",
        "e" * 64,
        cat,
        archive_path="inbox/ExternalHandbook__9ZxYwV.pdf",
        title="ExternalHandbook.pdf",
        third_party_paths=tp_paths,
        third_party_stems=tp_stems,
    )
    assert res == ("already_present", "src-tp-handbook")

    # Manifest check must fail closed if a non-third_party_ref row matches third-party override stem
    man = tmp_path / "man.jsonl"
    cov = tmp_path / "cov.json"
    man.write_text(
        json.dumps({
            "slug": "leak-1",
            "title": "Distributed Systems Primer",
            "ownership": "first_party",
            "source_system": "drive",
            "source_native_id": "id-leak",
            "content_sha256": "d" * 64,
            "archive_path": "inbox/distributed-systems-primer.pdf",
            "ingest_batch_id": "b1",
            "ingest_date": "2026-12-01",
            "original_date": "2026-11-01",
            "original_date_source": "drive_modified",
            "date_last_active": "2026-11-01",
            "resolution": "new",
        }) + "\n",
        encoding="utf-8",
    )
    cov.write_text(
        json.dumps({"sources": {"drive": {"seen": 1, "accepted": 1, "rejected": 0, "already_present": 0, "failed": 0}}}),
        encoding="utf-8",
    )
    rep = validate_manifest_and_coverage(
        manifest_path=man,
        coverage_path=cov,
        third_party_overrides_path=ov_p,
    )
    assert rep["status"] == "FAIL"
    assert "third_party_ref override" in "\n".join(rep["failures"])


def test_cli_bridge_and_tls_preflight_guardrails(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(OmniOpsError, match="--writers-stopped"):
        cluster_apply(target="t", config_dir=Path("."), writers_stopped=True)

    monkeypatch.setattr(
        "omnigraph_ops.preflight.list_targets",
        lambda bin_path="omnigraph": {
            "bad-http": {
                "kind": "server",
                "endpoint": "http://127.0.0.1:8081",
                "auth": {"provider": "token"},
            }
        },
    )
    monkeypatch.setattr(
        "omnigraph_ops.preflight.check_access",
        lambda **kwargs: {
            "protocol": 2,
            "actor_id": "act-pipeline",
            "actions": ["read", "export"],
            "graph_wide": ["read", "export"],
        },
    )
    errs = check_server_auth(target="bad-http", graph="g1")
    assert any("TLS guardrail" in e and "https://" in e for e in errs)
