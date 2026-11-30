"""Unit tests for RateLimitGate, cost_estimator, embed_runner, extract_schema, wave_dedupe, batch_loader, and manifest_check."""

from __future__ import annotations

import json
import math
import subprocess
from pathlib import Path

import pytest

from omnigraph_ops.batch_loader import load_jsonl_with_schema, plan_batches
from omnigraph_ops.cost_estimator import enforce_cost_gate, project_cost
from omnigraph_ops.embed_runner import run_embed_parallel
from omnigraph_ops.errors import OmniOpsError
from omnigraph_ops.extract_schema import run_schema_extraction, validate_verbatim_quote
from omnigraph_ops.manifest_check import (
    classify_against_catalog,
    load_existing_catalog,
    validate_manifest_and_coverage,
)
from omnigraph_ops.rate_limit import RateLimitGate, parse_retry_hint_seconds
from omnigraph_ops.schema_ir import parse_pg_schema
from omnigraph_ops.wave_dedupe import run_wave_dedupe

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


def test_cost_estimator_projection_and_fail_closed_gate() -> None:
    proj = project_cost(
        pilot_usage={"input_tokens": 100_000, "output_tokens": 20_000, "thought_tokens": 30_000},
        pilot_items=10,
        corpus_items=1000,
        model="gemini-4-hydrogen",
        service_tier="standard",
    )
    # 10M input * $2 + 5M (output+thought) * $10 = $70
    assert proj.projected_usd == 70.0
    assert proj.alternatives["gemini-3.8-flash"]["flex_or_batch_usd"] < 15.0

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
