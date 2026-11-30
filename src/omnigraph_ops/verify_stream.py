"""Constant-RAM streaming export verifier and dynamic GraphPolicy gate."""

from __future__ import annotations

import argparse
import importlib.util
import json
import math
import re
import subprocess
import sys
from collections import Counter, defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from omnigraph_ops.cli_bridge import open_export_stream, run_query
from omnigraph_ops.config_io import atomic_write_json, load_yaml_or_json
from omnigraph_ops.errors import EXIT_PREFLIGHT, EXIT_VERIFY, OmniOpsError
from omnigraph_ops.schema_ir import parse_pg_schema

DEFAULT_HYGIENE_PATTERNS: dict[str, str] = {
    "email": r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}",
    "aws_key": r"AKIA[0-9A-Z]{16}",
    "github_token": r"(?:ghp_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})",
    "private_key": r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----",
}


@dataclass(frozen=True)
class QuoteRule:
    child_type: str
    quote_field: str
    edge_type: str
    parent_type: str
    parent_text_field: str


def parse_quote_rule(spec: str) -> QuoteRule:
    # Syntax: ChildType.quote_field:EdgeType->ParentType.text_field
    m = re.fullmatch(
        r"([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*):([A-Za-z_][A-Za-z0-9_]*)->([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)",
        spec.strip(),
    )
    if not m:
        raise OmniOpsError(
            f"Invalid --quote-rule {spec!r}; expected Child.field:Edge->Parent.text_field",
            EXIT_PREFLIGHT,
        )
    return QuoteRule(
        child_type=m.group(1),
        quote_field=m.group(2),
        edge_type=m.group(3),
        parent_type=m.group(4),
        parent_text_field=m.group(5),
    )


def _scan_strings(
    obj: Any,
    path: str,
    compiled: list[tuple[str, re.Pattern[str]]],
    exempt_fields: set[str],
    leaks: list[str],
    current_field: str = "",
) -> None:
    if isinstance(obj, str):
        if current_field in exempt_fields:
            return
        for pname, pat in compiled:
            m = pat.search(obj)
            if m:
                leaks.append(f"HYGIENE {pname} ({m.group(0)[:24]}) at {path}")
    elif isinstance(obj, list):
        for i, item in enumerate(obj):
            _scan_strings(item, f"{path}[{i}]", compiled, exempt_fields, leaks, current_field)
    elif isinstance(obj, dict):
        for k, v in obj.items():
            _scan_strings(v, f"{path}.{k}", compiled, exempt_fields, leaks, k)


def verify_graph_stream(
    *,
    schema_path: Path,
    target: str = "",
    graph: str = "",
    branch: str = "main",
    actor: str = "",
    export_jsonl: Path | None = None,
    skip_queries: bool = False,
    governance_gq: Path | None = None,
    policy_query: str = "active_policies",
    hygiene_rules_path: Path | None = None,
    enable_default_hygiene: bool = False,
    quote_rules: list[QuoteRule] | None = None,
    forbidden_aliases_path: Path | None = None,
    prev_snapshot_json: Path | None = None,
    snapshot_out: Path | None = None,
    custom_checks_path: Path | None = None,
    bin_path: str = "omnigraph",
) -> dict[str, Any]:
    if export_jsonl is None and not target:
        raise OmniOpsError("Either --target or --export-jsonl is required", EXIT_PREFLIGHT)

    schema = parse_pg_schema(schema_path)
    vec_cols = schema.vector_columns()
    failures: list[str] = []

    compiled_hygiene: list[tuple[str, re.Pattern[str]]] = []
    exempt_by_type: dict[str, set[str]] = defaultdict(set)
    if hygiene_rules_path is not None:
        hcfg = load_yaml_or_json(hygiene_rules_path)
        for pname, regex_s in (hcfg.get("patterns") or {}).items():
            compiled_hygiene.append((str(pname), re.compile(str(regex_s))))
        for ntype, fields in (hcfg.get("exempt_fields") or {}).items():
            exempt_by_type[str(ntype)] = {str(f) for f in (fields or [])}
    elif enable_default_hygiene:
        for pname, regex_s in DEFAULT_HYGIENE_PATTERNS.items():
            compiled_hygiene.append((pname, re.compile(regex_s)))

    forbidden_by_type: dict[str, set[str]] = defaultdict(set)
    if forbidden_aliases_path is not None:
        acfg = load_yaml_or_json(forbidden_aliases_path)
        for ntype, entries in (acfg.get("types") or {}).items():
            for entry in entries or []:
                canon = str(entry.get("canonical_slug") or "")
                for fs in entry.get("forbidden_duplicate_slugs") or []:
                    if str(fs) != canon:
                        forbidden_by_type[str(ntype)].add(str(fs))

    # Gate 1: Dynamic GraphPolicy enforcement
    policy_results: dict[str, Any] = {}
    if not skip_queries:
        if not target:
            raise OmniOpsError("--target is required unless --skip-queries is passed", EXIT_PREFLIGHT)
        if governance_gq is None or not governance_gq.exists():
            raise OmniOpsError(f"Governance query file missing: {governance_gq}", EXIT_PREFLIGHT)
        pol_res = run_query(
            target=target,
            qfile=str(governance_gq),
            qname=policy_query,
            graph=graph,
            branch=branch,
            actor=actor,
            bin_path=bin_path,
        )
        for row in pol_res.get("rows", []):
            slug = str(row.get("p.slug") or row.get("slug") or "")
            sev = str(row.get("p.severity") or row.get("severity") or "error")
            cq = row.get("p.check_query") or row.get("check_query")
            if not cq:
                continue
            r = run_query(
                target=target,
                qfile=str(governance_gq),
                qname=str(cq),
                graph=graph,
                branch=branch,
                actor=actor,
                bin_path=bin_path,
            )
            rc = int(r.get("row_count", len(r.get("rows", []))))
            policy_results[slug] = {"severity": sev, "check_query": cq, "row_count": rc}
            if sev in ("error", "warning") and rc > 0:
                failures.append(f"GraphPolicy {slug} ({cq}) returned {rc} violating rows: {r.get('rows', [])[:3]}")

    # Gate 2: Constant-RAM Streaming Export Inspection
    q_rules = quote_rules or []
    needed_parent_fields: dict[str, set[str]] = defaultdict(set)
    needed_child_fields: dict[str, set[str]] = defaultdict(set)
    needed_edges: set[str] = set()
    for qr in q_rules:
        needed_parent_fields[qr.parent_type].add(qr.parent_text_field)
        needed_child_fields[qr.child_type].add(qr.quote_field)
        needed_edges.add(qr.edge_type)

    parent_texts: dict[tuple[str, str, str], str] = {}
    child_quotes: list[tuple[QuoteRule, str, str]] = []
    edge_links: dict[tuple[str, str], list[str]] = defaultdict(list)

    node_counts: Counter[str] = Counter()
    edge_counts: Counter[str] = Counter()
    slugs_by_type: dict[str, set[str]] = defaultdict(set)
    vectors_checked = 0
    bad_vectors: list[str] = []
    schema_errors: list[str] = []
    leaks: list[str] = []
    alias_collisions: list[str] = []
    custom_rows: list[dict[str, Any]] = []
    collect_custom = custom_checks_path is not None

    proc: subprocess.Popen[str] | None = None
    line_iter: Iterable[str]
    file_handle = None
    if export_jsonl is not None:
        file_handle = export_jsonl.open("r", encoding="utf-8")
        line_iter = file_handle
    else:
        proc = open_export_stream(target=target, branch=branch, graph=graph, bin_path=bin_path)
        assert proc.stdout is not None
        line_iter = proc.stdout

    try:
        for idx_line, line in enumerate(line_iter, start=1):
            stripped = line.strip()
            if not stripped:
                continue
            obj = json.loads(stripped)
            if collect_custom:
                custom_rows.append(obj)

            if "type" in obj:
                ntype = str(obj["type"])
                data = dict(obj.get("data") or {})
                node_counts[ntype] += 1

                if ntype not in schema.nodes:
                    schema_errors.append(f"Row {idx_line}: undeclared node type {ntype!r}")
                    continue

                kfields = schema.node_key_fields(ntype)
                slug = str(obj.get("id") or (data.get(kfields[0]) if kfields else data.get("slug")) or "")
                if slug:
                    slugs_by_type[ntype].add(slug)
                    if slug in forbidden_by_type.get(ntype, set()):
                        alias_collisions.append(f"{ntype}:{slug}")

                ident = f"{ntype}:{slug or idx_line}"

                # Validate and immediately pop vectors so memory stays constant
                for vprop, exp_dim in vec_cols.get(ntype, ()):
                    vec = data.pop(vprop, None)
                    if vec is not None:
                        vectors_checked += 1
                        if (
                            not isinstance(vec, list)
                            or len(vec) != exp_dim
                            or not all(isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(float(x)) for x in vec)
                        ):
                            bad_vectors.append(f"{ident}.{vprop}: invalid vector dim={len(vec) if isinstance(vec, list) else None} expected={exp_dim}")
                        else:
                            norm = math.sqrt(sum(float(x) * float(x) for x in vec))
                            if not (0.98 <= norm <= 1.02):
                                bad_vectors.append(f"{ident}.{vprop}: abnormal L2 norm={norm:.4f}")
                    del vec

                # Validate schema types/ranges/checks/enums (without re-checking popped vectors)
                for err in schema.validate_node_record(ntype, data):
                    schema_errors.append(f"{ident}: {err}")

                if compiled_hygiene:
                    _scan_strings(data, ident, compiled_hygiene, exempt_by_type.get(ntype, set()), leaks)

                for pfield in needed_parent_fields.get(ntype, ()):
                    if slug and isinstance(data.get(pfield), str):
                        parent_texts[(ntype, slug, pfield)] = str(data[pfield])

                if slug and ntype in needed_child_fields:
                    for qr in q_rules:
                        if qr.child_type == ntype and isinstance(data.get(qr.quote_field), str):
                            child_quotes.append((qr, slug, str(data[qr.quote_field])))

            elif "edge" in obj:
                etype = str(obj["edge"])
                edge_counts[etype] += 1
                if etype not in schema.edges:
                    schema_errors.append(f"Row {idx_line}: undeclared edge type {etype!r}")
                    continue
                edata = obj.get("data") or {}
                src = str(obj["from"])
                dst = str(obj["to"])
                if compiled_hygiene:
                    _scan_strings(edata, f"{etype}:{src}->{dst}", compiled_hygiene, set(), leaks)
                if etype in needed_edges:
                    edge_links[(etype, src)].append(dst)
            else:
                schema_errors.append(f"Row {idx_line}: neither 'type' nor 'edge'")
    finally:
        if file_handle is not None:
            file_handle.close()
        if proc is not None:
            assert proc.stderr is not None
            stderr_out = proc.stderr.read()
            rc = proc.wait()
            if rc != 0:
                raise OmniOpsError(f"omnigraph export failed (exit {rc}): {stderr_out[:600]}", EXIT_VERIFY)

    # Quote substring checks
    bad_quotes: list[str] = []
    for qr, child_slug, quote_val in child_quotes:
        parent_slugs = edge_links.get((qr.edge_type, child_slug), [])
        if not any(quote_val in parent_texts.get((qr.parent_type, ps, qr.parent_text_field), "") for ps in parent_slugs):
            bad_quotes.append(f"{qr.child_type}:{child_slug}.{qr.quote_field} quote={quote_val[:80]!r}")

    if bad_vectors:
        failures.append(f"Vector health errors ({len(bad_vectors)}): {bad_vectors[:5]}")
    if schema_errors:
        failures.append(f"Schema validation errors ({len(schema_errors)}): {schema_errors[:5]}")
    if leaks:
        failures.append(f"Hygiene leaks ({len(leaks)}): {leaks[:5]}")
    if bad_quotes:
        failures.append(f"Non-verbatim quotes ({len(bad_quotes)}): {bad_quotes[:5]}")
    if alias_collisions:
        failures.append(f"Forbidden duplicate alias slugs minted ({len(alias_collisions)}): {alias_collisions[:5]}")

    # Optional user domain extension hook
    if custom_checks_path is not None:
        spec = importlib.util.spec_from_file_location("omnigraph_ops_custom_checks", str(custom_checks_path))
        if spec is None or spec.loader is None:
            raise OmniOpsError(f"Cannot load --custom-checks module: {custom_checks_path}", EXIT_PREFLIGHT)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        fn = getattr(mod, "check", None)
        if not callable(fn):
            raise OmniOpsError(f"--custom-checks module {custom_checks_path} must define callable check(ctx)", EXIT_PREFLIGHT)
        extra_failures = fn({"rows": custom_rows, "node_counts": dict(node_counts), "edge_counts": dict(edge_counts)})
        failures.extend(str(x) for x in (extra_failures or []))

    # Gate 3: R8 Idempotency Snapshot
    snapshot = {
        "node_counts": dict(sorted(node_counts.items())),
        "edge_counts": dict(sorted(edge_counts.items())),
        "slugs_by_type": {k: sorted(v) for k, v in sorted(slugs_by_type.items())},
    }
    if snapshot_out is not None:
        atomic_write_json(snapshot_out, snapshot)

    if prev_snapshot_json is not None:
        if not prev_snapshot_json.exists():
            failures.append(f"R8: --prev-snapshot-json not found: {prev_snapshot_json}")
        else:
            prev = json.loads(prev_snapshot_json.read_text(encoding="utf-8"))
            if prev.get("node_counts") != snapshot["node_counts"]:
                failures.append(f"R8: node_counts drifted: prev={prev.get('node_counts')} curr={snapshot['node_counts']}")
            if prev.get("edge_counts") != snapshot["edge_counts"]:
                failures.append(f"R8: edge_counts drifted: prev={prev.get('edge_counts')} curr={snapshot['edge_counts']}")
            if prev.get("slugs_by_type") != snapshot["slugs_by_type"]:
                failures.append("R8: entity slug sets drifted on rerun")

    return {
        "status": "PASS" if not failures else "FAIL",
        "failure_count": len(failures),
        "failures": failures,
        "node_counts": dict(sorted(node_counts.items())),
        "edge_counts": dict(sorted(edge_counts.items())),
        "policy_checks": policy_results,
        "export_audit": {
            "vectors_checked": vectors_checked,
            "bad_vectors": len(bad_vectors),
            "schema_errors": len(schema_errors),
            "hygiene_leaks": len(leaks),
            "quotes_checked": len(child_quotes),
            "bad_quotes": len(bad_quotes),
            "alias_collisions": len(alias_collisions),
        },
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Constant-RAM streaming verifier and GraphPolicy gate.")
    parser.add_argument("--schema", required=True, help="Path to schema.pg")
    parser.add_argument("--target", default="", help="Graph dir, cluster dir, or server target")
    parser.add_argument("--graph", default="", help="Graph ID for cluster/server target")
    parser.add_argument("--branch", default="main")
    parser.add_argument("--as", dest="actor", default="", help="Actor assertion for served targets")
    parser.add_argument("--export-jsonl", default="", help="Verify exported JSONL file offline")
    parser.add_argument("--skip-queries", action="store_true")
    parser.add_argument("--governance-gq", default="", help="Path to governance .gq defining active_policies")
    parser.add_argument("--policy-query", default="active_policies")
    parser.add_argument("--hygiene-rules", default="", help="JSON/YAML patterns + exempt_fields")
    parser.add_argument("--default-hygiene", action="store_true")
    parser.add_argument("--quote-rule", action="append", default=[], help="Child.quote:Edge->Parent.text")
    parser.add_argument("--forbidden-aliases", default="", help="Optional aliases YAML/JSON")
    parser.add_argument("--prev-snapshot-json", default="")
    parser.add_argument("--snapshot-out", default="")
    parser.add_argument("--custom-checks", default="", help="Optional Python module defining check(ctx)->list[str]")
    parser.add_argument("--json-out", default="")
    args = parser.parse_args(argv)

    try:
        q_rules = [parse_quote_rule(r) for r in args.quote_rule]
        report = verify_graph_stream(
            schema_path=Path(args.schema),
            target=args.target,
            graph=args.graph,
            branch=args.branch,
            actor=args.actor,
            export_jsonl=Path(args.export_jsonl) if args.export_jsonl else None,
            skip_queries=args.skip_queries,
            governance_gq=Path(args.governance_gq) if args.governance_gq else None,
            policy_query=args.policy_query,
            hygiene_rules_path=Path(args.hygiene_rules) if args.hygiene_rules else None,
            enable_default_hygiene=args.default_hygiene,
            quote_rules=q_rules,
            forbidden_aliases_path=Path(args.forbidden_aliases) if args.forbidden_aliases else None,
            prev_snapshot_json=Path(args.prev_snapshot_json) if args.prev_snapshot_json else None,
            snapshot_out=Path(args.snapshot_out) if args.snapshot_out else None,
            custom_checks_path=Path(args.custom_checks) if args.custom_checks else None,
        )
        if args.json_out:
            atomic_write_json(Path(args.json_out), report)
        print(json.dumps(report, indent=2))
        return 0 if report["status"] == "PASS" else EXIT_VERIFY
    except OmniOpsError as exc:
        print(json.dumps({"status": "FAIL", "error": exc.detail}, indent=2))
        return exc.exit_code


if __name__ == "__main__":
    sys.exit(main())
