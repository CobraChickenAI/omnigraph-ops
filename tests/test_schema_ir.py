"""Unit tests for `.pg` SchemaIR parsing, compilation, and record validation."""

from __future__ import annotations

import pytest

from omnigraph_ops.errors import OmniOpsError
from omnigraph_ops.schema_ir import parse_pg_schema

SAMPLE_PG = """
// Sample 3-layer domain-agnostic schema
interface Searchable {
    search_text: String @index
    embedding: Vector(8)? @embed("search_text") @index
}

node SourceItem
    @instruction("Raw input source.")
{
    slug: String @key
    title: String @index
    kind: enum(doc, note, ref-book) @index
    char_count: I64
    published_at: DateTime?
    @range(char_count, 0..)
    @check(slug, "^[a-z0-9-]+$")
}

node Span {
    slug: String @key
    ordinal: I32
    text: String @index
    embedding: Vector(8)? @embed("text") @index
    @range(ordinal, 1..1000)
}

node Claim implements Searchable {
    slug: String @key
    kind: enum(fact, decision, question) @index
    statement: String @index
    quote: String?
    tags: [String]?
    @key(slug)
}

edge SpanOf: Span -> SourceItem @card(1..1) {
    @key(@src, @dst)
}

edge DerivedFrom: Claim -> Span @card(1..) {
    @key(@src, @dst)
}

edge ClaimRelation: Claim -> Claim {
    relation: enum(supports, contradicts, supersedes)
    note: String?
    @key(@src, @dst, relation)
}
"""


def test_parse_interfaces_nodes_edges_and_specs() -> None:
    ir = parse_pg_schema(SAMPLE_PG)
    assert set(ir.interfaces) == {"Searchable"}
    assert set(ir.nodes) == {"SourceItem", "Span", "Claim"}
    assert set(ir.edges) == {"SpanOf", "DerivedFrom", "ClaimRelation"}

    assert ir.edge_endpoints() == {
        "SpanOf": ("Span", "SourceItem"),
        "DerivedFrom": ("Claim", "Span"),
        "ClaimRelation": ("Claim", "Claim"),
    }
    assert ir.required_outgoing_edges("Span") == {"SpanOf"}
    assert ir.required_outgoing_edges("Claim") == {"DerivedFrom"}
    assert ir.edge_key_fields("ClaimRelation") == ("relation",)
    assert ir.node_key_fields("Claim") == ("slug",)

    spec = ir.embed_spec()
    assert spec == {
        "dimension": 8,
        "types": {
            "Span": {"target": "embedding", "fields": ["text"]},
            "Claim": {"target": "embedding", "fields": ["search_text"]},
        },
    }

    jschema = ir.compile_extraction_json_schema("Claim", exclude_fields=["slug", "search_text"])
    item_props = jschema["properties"]["items"]["items"]["properties"]
    assert "embedding" not in item_props
    assert item_props["kind"]["enum"] == ["fact", "decision", "question"]
    assert item_props["quote"]["type"] == ["string", "null"]


def test_validate_node_record_catches_constraints() -> None:
    ir = parse_pg_schema(SAMPLE_PG)

    ok_errs = ir.validate_node_record(
        "SourceItem",
        {
            "slug": "item-1",
            "title": "Item 1",
            "kind": "ref-book",
            "char_count": 42,
            "published_at": "2026-11-30T01:02:03.456Z",
        },
    )
    assert ok_errs == []

    bad_errs = ir.validate_node_record(
        "SourceItem",
        {
            "slug": "BAD SLUG!",
            "kind": "invalid",
            "char_count": -5,
            "published_at": "2026-11-30T01:02:03.123456Z",
        },
    )
    joined = "\n".join(bad_errs)
    assert "SourceItem.title is required" in joined
    assert "invalid enum 'invalid'" in joined
    assert "< @range min" in joined
    assert "failed @check" in joined
    assert "precision exceeds milliseconds" in joined


def test_embed_spec_rejects_mixed_dimensions() -> None:
    mixed = """
    node A {
        slug: String @key
        text: String
        embedding: Vector(8)? @embed("text")
    }
    node B {
        slug: String @key
        text: String
        embedding: Vector(16)? @embed("text")
    }
    """
    ir = parse_pg_schema(mixed)
    with pytest.raises(OmniOpsError, match="mixed vector dimensions"):
        ir.embed_spec()
    assert ir.embed_spec(["A"])["dimension"] == 8
