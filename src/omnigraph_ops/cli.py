"""Unified CLI entrypoint for omnigraph-ops."""

from __future__ import annotations

import json
import sys
from pathlib import Path

from omnigraph_ops import (
    batch_loader,
    cost_estimator,
    embed_runner,
    extract_schema,
    local_tls,
    manifest_check,
    pairwise,
    preflight,
    verify_stream,
    wave_dedupe,
)
from omnigraph_ops.errors import EXIT_PREFLIGHT, OmniOpsError
from omnigraph_ops.schema_ir import parse_pg_schema

SUBCOMMANDS = {
    "preflight": preflight.main,
    "estimate-cost": cost_estimator.main,
    "extract": extract_schema.main,
    "embed": embed_runner.main,
    "dedupe": wave_dedupe.main,
    "load": batch_loader.main,
    "verify": verify_stream.main,
    "manifest-check": manifest_check.main,
    "screen-citations": pairwise.main,
    "tls-gateway": local_tls.main,
}


def _schema_inspect(argv: list[str]) -> int:
    if len(argv) < 2 or argv[0] != "--schema":
        print(json.dumps({"status": "FAIL", "error": "Usage: omnigraph-ops schema-inspect --schema <schema.pg>"}))
        return EXIT_PREFLIGHT
    try:
        ir = parse_pg_schema(Path(argv[1]))
        payload = {
            "status": "PASS",
            "interfaces": sorted(ir.interfaces.keys()),
            "node_count": len(ir.nodes),
            "edge_count": len(ir.edges),
            "nodes": sorted(ir.nodes.keys()),
            "edges": {name: [e.src_type, e.dst_type, e.card_min, e.card_max] for name, e in sorted(ir.edges.items())},
            "vector_columns": ir.vector_columns(),
        }
        print(json.dumps(payload, indent=2))
        return 0
    except OmniOpsError as exc:
        print(json.dumps({"status": "FAIL", "error": exc.detail}, indent=2))
        return exc.exit_code


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if not args or args[0] in ("-h", "--help"):
        names = ", ".join(sorted([*SUBCOMMANDS.keys(), "schema-inspect"]))
        print(f"Usage: omnigraph-ops <{names}> [args...]")
        return 0
    cmd, rest = args[0], args[1:]
    if cmd == "schema-inspect":
        return _schema_inspect(rest)
    fn = SUBCOMMANDS.get(cmd)
    if fn is None:
        print(json.dumps({"status": "FAIL", "error": f"Unknown subcommand: {cmd!r}"}))
        return EXIT_PREFLIGHT
    return fn(rest)


if __name__ == "__main__":
    sys.exit(main())
