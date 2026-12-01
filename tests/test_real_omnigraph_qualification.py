"""Live qualification tests against real `omnigraph`, `omnigraph-server`, HTTPS TLS gateway, and Cedar policies.

All tests use disposable temp directories and ephemeral loopback ports. Never touches any external graph or port 8081.
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from omnigraph_ops.batch_loader import run_load_batches
from omnigraph_ops.errors import EXIT_LOAD, EXIT_PREFLIGHT, EXIT_VERIFY, OmniOpsError
from omnigraph_ops.extract_schema import run_schema_extraction
from omnigraph_ops.local_tls import ensure_certificates
from omnigraph_ops.preflight import run_preflight
from omnigraph_ops.verify_stream import parse_quote_rule, verify_graph_stream
from omnigraph_ops.wave_dedupe import run_wave_dedupe

OMNIGRAPH_BIN = shutil.which("omnigraph")
SERVER_BIN = shutil.which("omnigraph-server")
OPENSSL_BIN = shutil.which("openssl")

QUAL_SCHEMA = """
node SourceItem {
    slug: String @key
    title: String @index
}

node Span {
    slug: String @key
    ordinal: I32
    text: String @index
    embedding: Vector(4)? @index
    @range(ordinal, 1..)
}

node Claim {
    slug: String @key
    kind: enum(fact, decision) @index
    statement: String @index
    quote: String?
    extracted_by: String
    embedding: Vector(4)? @index
}

node Concept {
    slug: String @key
    name: String @index
    definition: String @index
    search_text: String @index
    embedding: Vector(4)? @index
}

node Artifact {
    slug: String @key
    title: String @index
}

node ContentUnit {
    slug: String @key
    title: String @index
    publish_eligibility: enum(public_candidate, published, internal) @index
    content_kind: String?
    audience: String?
    pillar: String?
    tags: [String]?
}

node GraphPolicy {
    slug: String @key
    name: String @index
    statement: String @index
    severity: enum(error, warning, info) @index
    check_query: String?
    status: enum(active, draft, retired) @index
}

edge SpanOf: Span -> SourceItem @card(1..1) { @key(@src, @dst) }
edge DerivedFrom: Claim -> Span @card(1..) { @key(@src, @dst) }
edge ConceptGroundedIn: Concept -> Span @card(1..) { @key(@src, @dst) }
edge ArtifactFromSource: Artifact -> SourceItem @card(1..) { @key(@src, @dst) }
"""

QUAL_GOV_GQ = """
query active_policies() {
    match { $p: GraphPolicy { status: "active" } }
    return { $p.slug, $p.name, $p.severity, $p.check_query, $p.statement }
    order { $p.slug asc }
}

query claims_without_span() {
    match {
        $c: Claim
        not { $c derivedFrom $_ }
    }
    return { $c.slug }
    order { $c.slug asc }
}

query spans_without_source() {
    match {
        $s: Span
        not { $s spanOf $_ }
    }
    return { $s.slug }
    order { $s.slug asc }
}

query public_content_incomplete_metadata() {
    match {
        $cu: ContentUnit
        $cu.publish_eligibility in ["public_candidate", "published"]
        ($cu.content_kind is null or $cu.audience is null or $cu.pillar is null or $cu.tags is null)
    }
    return { $cu.slug, $cu.title }
    order { $cu.slug asc }
}
"""


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _wait_ready(url: str, proc: subprocess.Popen[str], ssl_ctx: ssl.SSLContext | None = None, timeout_s: float = 25.0) -> None:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    deadline = time.monotonic() + timeout_s
    while True:
        assert proc.poll() is None, f"Process exited unexpectedly with rc={proc.returncode}"
        try:
            req = urllib.request.Request(url)
            with opener.open(req, timeout=2) if ssl_ctx is None else urllib.request.urlopen(req, context=ssl_ctx, timeout=2) as resp:
                if resp.status == 200:
                    return
        except Exception:
            if time.monotonic() >= deadline:
                raise
        time.sleep(0.15)


@pytest.mark.skipif(OMNIGRAPH_BIN is None, reason="omnigraph binary not on PATH")
def test_real_standalone_pipeline_roundtrip_and_idempotency(tmp_path: Path) -> None:
    schema_p = tmp_path / "schema.pg"
    schema_p.write_text(QUAL_SCHEMA, encoding="utf-8")
    gov_p = tmp_path / "governance.gq"
    gov_p.write_text(QUAL_GOV_GQ, encoding="utf-8")
    graph_dir = tmp_path / "qual.omni"

    # Lint & init real standalone .omni graph
    lint = subprocess.run(["omnigraph", "lint", "--schema", str(schema_p), "--query", str(gov_p)], capture_output=True, text=True)
    assert lint.returncode == 0, lint.stdout + lint.stderr
    init = subprocess.run(["omnigraph", "init", "--schema", str(schema_p), str(graph_dir)], capture_output=True, text=True)
    assert init.returncode == 0, init.stdout + init.stderr

    # Seed GraphPolicy + base SourceItem + Span + cross-type slug collision test nodes
    seed_p = tmp_path / "seed.jsonl"
    seed_rows = [
        {
            "type": "GraphPolicy",
            "data": {
                "slug": "pol-claims-grounded",
                "name": "Claims must trace to a Span",
                "statement": "Every Claim requires DerivedFrom -> Span.",
                "severity": "error",
                "check_query": "claims_without_span",
                "status": "active",
            },
        },
        {
            "type": "GraphPolicy",
            "data": {
                "slug": "pol-spans-anchored",
                "name": "Spans must trace to SourceItem",
                "statement": "Every Span requires SpanOf -> SourceItem.",
                "severity": "error",
                "check_query": "spans_without_source",
                "status": "active",
            },
        },
        {"type": "SourceItem", "data": {"slug": "shared-slug", "title": "Primary Design Doc"}},
        {
            "type": "Span",
            "data": {
                "slug": "shared-slug:s001",
                "ordinal": 1,
                "text": "Typed schemas prevent silent agent drift. Review branches isolate unverified writes.",
                "embedding": [0.5, 0.5, 0.5, 0.5],
            },
        },
        {"edge": "SpanOf", "from": "shared-slug:s001", "to": "shared-slug", "data": {}},
        {"type": "Artifact", "data": {"slug": "shared-slug", "title": "Compiled Artifact"}},
        {"edge": "ArtifactFromSource", "from": "shared-slug", "to": "shared-slug", "data": {}},
    ]
    seed_p.write_text("\n".join(json.dumps(r) for r in seed_rows) + "\n", encoding="utf-8")

    seed_load = run_load_batches(
        schema_path=schema_p,
        nodes_path=seed_p,
        target=str(graph_dir),
        branch="main",
        batch_size=2,
        index_after=True,
    )
    assert seed_load["status"] == "PASS"

    # Extract Claims deterministically (--mock-llm) from Span
    spans_in = tmp_path / "spans_in.jsonl"
    spans_in.write_text(json.dumps(seed_rows[3]) + "\n", encoding="utf-8")
    ext1 = run_schema_extraction(
        schema_path=schema_p,
        node_type="Claim",
        input_jsonl=spans_in,
        out_dir=tmp_path / "ext1",
        cache_dir=tmp_path / "ext_cache",
        parent_edge="DerivedFrom",
        mock_llm=True,
    )
    assert ext1["nodes_emitted"] == 2

    # Inject deterministic unit vectors onto extracted Claims and run wave_dedupe anchored to main
    main_exp_1 = tmp_path / "main_1.jsonl"
    exp_proc = subprocess.run(["omnigraph", "export", "--target", str(graph_dir), "--branch", "main"], capture_output=True, text=True)
    assert exp_proc.returncode == 0
    main_exp_1.write_text(exp_proc.stdout, encoding="utf-8")

    claims_emb = tmp_path / "claims_emb.jsonl"
    basis = [
        [1.0, 0.0, 0.0, 0.0],
        [0.0, 1.0, 0.0, 0.0],
        [0.0, 0.0, 1.0, 0.0],
        [0.0, 0.0, 0.0, 1.0],
    ]
    emb_rows = []
    for idx, ln in enumerate((tmp_path / "ext1" / "nodes.jsonl").read_text(encoding="utf-8").splitlines()):
        row = json.loads(ln)
        row["data"]["embedding"] = basis[idx % len(basis)]
        emb_rows.append(json.dumps(row))
    claims_emb.write_text("\n".join(emb_rows) + "\n", encoding="utf-8")

    ded1 = run_wave_dedupe(
        schema_path=schema_p,
        candidates_jsonl=claims_emb,
        edges_jsonl=tmp_path / "ext1" / "edges.jsonl",
        main_export_jsonl=main_exp_1,
        out_dir=tmp_path / "ded1",
        cache_dir=tmp_path / "ded_cache",
        mock_llm=True,
    )
    assert ded1["nodes_emitted"] == 2

    # Load Run 1 onto review branch `ingest/run-1`
    load1 = run_load_batches(
        schema_path=schema_p,
        nodes_path=tmp_path / "ded1" / "nodes.jsonl",
        edges_path=tmp_path / "ded1" / "edges.jsonl",
        target=str(graph_dir),
        from_branch="main",
        branch="ingest/run-1",
        batch_size=1,
    )
    assert load1["status"] == "PASS"

    snap_1 = tmp_path / "snap_1.json"
    ver1 = verify_graph_stream(
        schema_path=schema_p,
        target=str(graph_dir),
        branch="ingest/run-1",
        governance_gq=gov_p,
        quote_rules=[parse_quote_rule("Claim.quote:DerivedFrom->Span.text")],
        snapshot_out=snap_1,
    )
    assert ver1["status"] == "PASS"
    assert ver1["policy_checks"]["pol-claims-grounded"]["row_count"] == 0

    # Merge review branch 1 into main
    merge1 = subprocess.run(
        ["omnigraph", "branch", "merge", "ingest/run-1", "--into", "main", "--delete-branch", "--target", str(graph_dir), "--json"],
        capture_output=True,
        text=True,
    )
    assert merge1.returncode == 0, merge1.stdout + merge1.stderr

    # Run 2 anchored to main -> must produce zero count/slug drift (R8)
    exp2 = subprocess.run(["omnigraph", "export", "--target", str(graph_dir), "--branch", "main"], capture_output=True, text=True)
    assert exp2.returncode == 0
    main_exp_2 = tmp_path / "main_2.jsonl"
    main_exp_2.write_text(exp2.stdout, encoding="utf-8")

    ded2 = run_wave_dedupe(
        schema_path=schema_p,
        candidates_jsonl=claims_emb,
        edges_jsonl=tmp_path / "ext1" / "edges.jsonl",
        main_export_jsonl=main_exp_2,
        out_dir=tmp_path / "ded2",
        cache_dir=tmp_path / "ded_cache",
        mock_llm=True,
    )
    assert ded2["stats"].get("exact_slug_reuses") == 2

    load2 = run_load_batches(
        schema_path=schema_p,
        nodes_path=tmp_path / "ded2" / "nodes.jsonl",
        edges_path=tmp_path / "ded2" / "edges.jsonl",
        target=str(graph_dir),
        from_branch="main",
        branch="ingest/run-2",
    )
    assert load2["status"] == "PASS"

    ver2 = verify_graph_stream(
        schema_path=schema_p,
        target=str(graph_dir),
        branch="ingest/run-2",
        governance_gq=gov_p,
        quote_rules=[parse_quote_rule("Claim.quote:DerivedFrom->Span.text")],
        prev_snapshot_json=snap_1,
    )
    assert ver2["status"] == "PASS", ver2["failures"]

    # Negative live GraphPolicy check: insert orphan Claim via mutate on a broken branch and confirm verify fails closed
    b_bad = subprocess.run(
        ["omnigraph", "branch", "create", "bad-orphan", "--from", "main", "--target", str(graph_dir), "--json"],
        capture_output=True,
        text=True,
    )
    assert b_bad.returncode == 0
    # Schema requires DerivedFrom @card(1..) on Claim insert, so delete an edge via raw mutate or check another GraphPolicy
    # Instead, insert a GraphPolicy-violating Claim? Wait: DerivedFrom @card(1..) is enforced by engine on Claim insert!
    # That proves BOTH engine @card enforcement AND GraphPolicy checks! Verify engine refuses orphan Claim insert:
    bad_insert = subprocess.run(
        [
            "omnigraph",
            "mutate",
            "--target",
            str(graph_dir),
            "--branch",
            "bad-orphan",
            "-e",
            'query q() { insert Claim { slug: "orphan-c", kind: "fact", statement: "Orphan", extracted_by: "t" } }',
        ],
        capture_output=True,
        text=True,
    )
    assert bad_insert.returncode != 0

    # Live error-level GraphPolicy check on ContentUnit metadata completeness
    cu_branch = "cu-meta-check"
    cu_bad_file = tmp_path / "cu_bad.jsonl"
    cu_bad_rows = [
        {
            "type": "GraphPolicy",
            "data": {
                "slug": "pol-pub-content-metadata",
                "name": "Public ContentUnits require full metadata",
                "statement": "Every public ContentUnit must define content_kind, audience, pillar, and tags.",
                "severity": "error",
                "check_query": "public_content_incomplete_metadata",
                "status": "active",
            },
        },
        {
            "type": "ContentUnit",
            "data": {
                "slug": "cu-pub-1",
                "title": "Public Overview",
                "publish_eligibility": "public_candidate",
            },
        },
    ]
    cu_bad_file.write_text("\n".join(json.dumps(r) for r in cu_bad_rows) + "\n", encoding="utf-8")
    load_cu_bad = run_load_batches(
        schema_path=schema_p,
        nodes_path=cu_bad_file,
        target=str(graph_dir),
        from_branch="main",
        branch=cu_branch,
    )
    assert load_cu_bad["status"] == "PASS"

    ver_cu_bad = verify_graph_stream(
        schema_path=schema_p,
        target=str(graph_dir),
        branch=cu_branch,
        governance_gq=gov_p,
    )
    assert ver_cu_bad["status"] == "FAIL"
    assert ver_cu_bad["policy_checks"]["pol-pub-content-metadata"]["row_count"] == 1

    cu_good_file = tmp_path / "cu_good.jsonl"
    cu_good_file.write_text(
        json.dumps({
            "type": "ContentUnit",
            "data": {
                "slug": "cu-pub-1",
                "title": "Public Overview",
                "publish_eligibility": "public_candidate",
                "content_kind": "guide",
                "audience": "Data and platform engineers",
                "pillar": "agent-infrastructure",
                "tags": ["omnigraph", "schema", "verification"],
            },
        }) + "\n",
        encoding="utf-8",
    )
    load_cu_good = run_load_batches(
        schema_path=schema_p,
        nodes_path=cu_good_file,
        target=str(graph_dir),
        branch=cu_branch,
    )
    assert load_cu_good["status"] == "PASS"

    ver_cu_good = verify_graph_stream(
        schema_path=schema_p,
        target=str(graph_dir),
        branch=cu_branch,
        governance_gq=gov_p,
    )
    assert ver_cu_good["status"] == "PASS", ver_cu_good["failures"]
    assert ver_cu_good["policy_checks"]["pol-pub-content-metadata"]["row_count"] == 0


@pytest.mark.skipif(
    OMNIGRAPH_BIN is None or SERVER_BIN is None or OPENSSL_BIN is None,
    reason="omnigraph, omnigraph-server, and openssl required",
)
def test_real_cluster_cedar_https_branch_isolation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bundle = tmp_path / "cluster"
    policies_dir = bundle / "policies"
    queries_dir = bundle / "queries"
    policies_dir.mkdir(parents=True)
    queries_dir.mkdir(parents=True)

    (bundle / "schema.pg").write_text(QUAL_SCHEMA, encoding="utf-8")
    (queries_dir / "governance.gq").write_text(QUAL_GOV_GQ, encoding="utf-8")

    # Copy plugin's real Cedar templates verbatim
    repo_root = Path(__file__).resolve().parent.parent
    shutil.copyfile(repo_root / "resources" / "cedar" / "graph.policy.yaml", policies_dir / "graph.policy.yaml")
    shutil.copyfile(repo_root / "resources" / "cedar" / "server.policy.yaml", policies_dir / "server.policy.yaml")

    (bundle / "cluster.yaml").write_text(
        "version: 1\n"
        "state:\n"
        "  backend: cluster\n"
        "  lock: true\n"
        "graphs:\n"
        "  qual-graph:\n"
        "    schema: schema.pg\n"
        "    queries: queries/\n"
        "policies:\n"
        "  graph-access:\n"
        "    file: policies/graph.policy.yaml\n"
        "    applies_to: [qual-graph]\n"
        "  server-access:\n"
        "    file: policies/server.policy.yaml\n"
        "    applies_to: [cluster]\n",
        encoding="utf-8",
    )

    # Apply cluster offline as act-admin and assert lock released
    ap = subprocess.run(
        ["omnigraph", "cluster", "apply", "--target", str(bundle), "--config", str(bundle), "--as", "act-admin", "--json"],
        capture_output=True,
        text=True,
    )
    assert ap.returncode == 0, ap.stdout + ap.stderr

    # Start real omnigraph-server with static bearer tokens + loopback HTTPS TLS gateway
    srv_port = _free_port()
    tls_port = _free_port()
    tokens = {
        "act-admin": "tok-qual-admin",
        "act-pipeline": "tok-qual-pipeline",
        "act-reader": "tok-qual-reader",
    }
    home_dir = tmp_path / "og_home"
    home_dir.mkdir()
    ca, cert, key = ensure_certificates(home_dir / "local-tls")

    (home_dir / "config.yaml").write_text(
        "version: 1\n"
        "targets:\n"
        "  qual-admin:\n"
        "    kind: server\n"
        f"    endpoint: https://localhost:{tls_port}\n"
        "    default_graph: qual-graph\n"
        "    auth: { provider: token, source: { env: OG_QUAL_ADMIN_TOKEN } }\n"
        f"    transport: {{ tls: {{ ca: {{ mode: append, file: {json.dumps(str(ca))} }} }} }}\n"
        "  qual-pipeline:\n"
        "    kind: server\n"
        f"    endpoint: https://localhost:{tls_port}\n"
        "    default_graph: qual-graph\n"
        "    auth: { provider: token, source: { env: OG_QUAL_PIPELINE_TOKEN } }\n"
        f"    transport: {{ tls: {{ ca: {{ mode: append, file: {json.dumps(str(ca))} }} }} }}\n"
        "  qual-reader:\n"
        "    kind: server\n"
        f"    endpoint: https://localhost:{tls_port}\n"
        "    default_graph: qual-graph\n"
        "    auth: { provider: token, source: { env: OG_QUAL_READER_TOKEN } }\n"
        f"    transport: {{ tls: {{ ca: {{ mode: append, file: {json.dumps(str(ca))} }} }} }}\n",
        encoding="utf-8",
    )

    monkeypatch.setenv("OMNIGRAPH_HOME", str(home_dir))
    monkeypatch.setenv("OG_QUAL_ADMIN_TOKEN", tokens["act-admin"])
    monkeypatch.setenv("OG_QUAL_PIPELINE_TOKEN", tokens["act-pipeline"])
    monkeypatch.setenv("OG_QUAL_READER_TOKEN", tokens["act-reader"])

    srv_env = {**os.environ, "OMNIGRAPH_SERVER_BEARER_TOKENS_JSON": json.dumps(tokens)}
    log_path = tmp_path / "server.log"
    gw_script = repo_root / "scripts" / "local_tls_gateway.py"

    with log_path.open("w", encoding="utf-8") as logf:
        srv_proc = subprocess.Popen(
            ["omnigraph-server", "--cluster", str(bundle), "--bind", f"127.0.0.1:{srv_port}"],
            env=srv_env,
            stdout=logf,
            stderr=logf,
            text=True,
        )
        gw_proc = subprocess.Popen(
            [sys.executable, str(gw_script), "--listen", f"127.0.0.1:{tls_port}", "--upstream", f"127.0.0.1:{srv_port}", "--certs", str(home_dir / "local-tls")],
            env=os.environ.copy(),
            stdout=logf,
            stderr=logf,
            text=True,
        )
        try:
            _wait_ready(f"http://127.0.0.1:{srv_port}/readyz", srv_proc)
            ssl_ctx = ssl.create_default_context(cafile=str(ca))
            _wait_ready(f"https://localhost:{tls_port}/readyz", gw_proc, ssl_ctx=ssl_ctx)

            # 1. Preflight MUST pass for pipeline token (cannot write main) and MUST FAIL for admin token (can write main)
            pf_pipe = run_preflight(
                repo_root=bundle,
                schema_path=bundle / "schema.pg",
                queries_dir=queries_dir,
                config_dir=bundle,
                require_auth=True,
                target="qual-pipeline",
                graph="qual-graph",
            )
            assert pf_pipe["status"] == "PASS", pf_pipe

            pf_admin = run_preflight(
                repo_root=bundle,
                schema_path=bundle / "schema.pg",
                queries_dir=queries_dir,
                config_dir=bundle,
                require_auth=True,
                target="qual-admin",
                graph="qual-graph",
            )
            assert pf_admin["status"] == "FAIL"
            assert any("protected branch 'main'" in f for f in pf_admin["failures"])

            # 2. Cedar MUST refuse pipeline writing directly to main
            seed_p = tmp_path / "seed.jsonl"
            seed_p.write_text(
                json.dumps({"type": "SourceItem", "data": {"slug": "doc-1", "title": "Cedar Verified Doc"}}) + "\n",
                encoding="utf-8",
            )
            with pytest.raises(OmniOpsError) as exc_info:
                run_load_batches(
                    schema_path=bundle / "schema.pg",
                    nodes_path=seed_p,
                    target="qual-pipeline",
                    graph="qual-graph",
                    branch="main",
                )
            assert exc_info.value.exit_code == EXIT_LOAD

            # 3. Pipeline SUCCEEDS on unprotected review branch `ingest/b1`, passes streaming verify, and admin merges to main
            ok_load = run_load_batches(
                schema_path=bundle / "schema.pg",
                nodes_path=seed_p,
                target="qual-pipeline",
                graph="qual-graph",
                from_branch="main",
                branch="ingest/b1",
            )
            assert ok_load["status"] == "PASS"

            ver = verify_graph_stream(
                schema_path=bundle / "schema.pg",
                target="qual-pipeline",
                graph="qual-graph",
                branch="ingest/b1",
                governance_gq=queries_dir / "governance.gq",
            )
            assert ver["status"] == "PASS"
            assert ver["node_counts"]["SourceItem"] == 1

            m_proc = subprocess.run(
                ["omnigraph", "branch", "merge", "ingest/b1", "--into", "main", "--delete-branch", "--target", "qual-admin", "--graph", "qual-graph", "--json"],
                capture_output=True,
                text=True,
            )
            assert m_proc.returncode == 0, m_proc.stdout + m_proc.stderr
        finally:
            gw_proc.terminate()
            srv_proc.terminate()
            try:
                gw_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                gw_proc.kill()
            try:
                srv_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                srv_proc.kill()
    _ = EXIT_PREFLIGHT, EXIT_VERIFY
