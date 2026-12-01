"""Fail-closed Stage 0 pre-flight gate for Omnigraph builds and ingest pipelines."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from omnigraph_ops.cli_bridge import (
    TESTED_MAX_VERSION,
    check_access,
    detect_cli_version,
    detect_server_version,
    list_targets,
)
from omnigraph_ops.config_io import load_yaml_or_json
from omnigraph_ops.errors import EXIT_PREFLIGHT, OmniOpsError
from omnigraph_ops.schema_ir import parse_pg_schema

GRAPH_ID_RE = re.compile(r"^[a-zA-Z0-9-]{1,64}$")


def check_derived_isolation(
    repo_root: Path,
    derived_dirs: Sequence[str],
    out_dir: Path | None = None,
) -> list[str]:
    if not (repo_root / ".git").exists():
        return []
    failures: list[str] = []
    for rel in derived_dirs:
        p = subprocess.run(
            ["git", "-C", str(repo_root), "check-ignore", "-q", f"{rel}/.probe"],
            capture_output=True,
            text=True,
        )
        if p.returncode != 0:
            failures.append(f"Isolation: '{rel}/' is not ignored by .gitignore")

    st = subprocess.run(
        ["git", "-C", str(repo_root), "status", "--porcelain", "--untracked-files=all"],
        capture_output=True,
        text=True,
    )
    if st.returncode != 0:
        failures.append(f"Isolation: git status failed: {st.stderr.strip()}")
    else:
        for line in st.stdout.splitlines():
            if not line.strip():
                continue
            path_part = line[3:].strip().split(" -> ")[-1]
            for prefix in derived_dirs:
                if path_part == prefix or path_part.startswith(prefix + "/"):
                    failures.append(f"Isolation: derived artifact visible in git status: {line}")

    if out_dir is not None:
        abs_root = repo_root.resolve()
        abs_out = out_dir.resolve()
        if abs_out == abs_root or abs_root in abs_out.parents:
            rel_out = abs_out.relative_to(abs_root)
            if str(rel_out) == ".":
                failures.append("Isolation: --out-dir cannot be repo root")
            else:
                probe = str(rel_out / ".probe") if (abs_out.is_dir() or not abs_out.exists()) else str(rel_out)
                ig = subprocess.run(
                    ["git", "-C", str(repo_root), "check-ignore", "-q", probe],
                    capture_output=True,
                    text=True,
                )
                if ig.returncode != 0:
                    failures.append(f"Isolation: --out-dir '{rel_out}' inside repo is not gitignored")
    return failures


def check_schema_and_cluster(
    *,
    schema_path: Path | None,
    queries_dir: Path | None,
    config_dir: Path | None,
    bin_path: str = "omnigraph",
) -> list[str]:
    failures: list[str] = []
    if schema_path is not None:
        if not schema_path.exists():
            failures.append(f"Missing schema file: {schema_path}")
        else:
            try:
                parse_pg_schema(schema_path)
            except OmniOpsError as exc:
                failures.append(f"SchemaIR parse failure: {exc.detail}")

            if queries_dir is not None and queries_dir.exists():
                for qfile in sorted(queries_dir.glob("*.gq")):
                    p = subprocess.run(
                        [bin_path, "lint", "--schema", str(schema_path), "--query", str(qfile)],
                        capture_output=True,
                        text=True,
                    )
                    if p.returncode != 0:
                        failures.append(
                            f"Lint failed on {qfile.name}: {(p.stdout + p.stderr).strip()[-400:]}"
                        )

    if config_dir is not None and (config_dir / "cluster.yaml").exists():
        try:
            cluster_cfg = load_yaml_or_json(config_dir / "cluster.yaml")
            for gid in (cluster_cfg.get("graphs") or {}).keys():
                if not GRAPH_ID_RE.match(str(gid)):
                    failures.append(
                        f"Invalid graph_id {gid!r} in cluster.yaml: must match ^[a-zA-Z0-9-]{{1,64}}$ (no underscores)"
                    )
        except Exception as exc:
            failures.append(f"Failed reading cluster.yaml: {exc}")

        cv = subprocess.run(
            [bin_path, "cluster", "validate", "--config", str(config_dir)],
            capture_output=True,
            text=True,
        )
        if cv.returncode != 0:
            failures.append(f"Cluster validate failed: {(cv.stdout + cv.stderr).strip()[-400:]}")
    return failures


def check_single_canon(repo_root: Path, canonical_store: str = "") -> list[str]:
    stores: list[str] = []
    for p in repo_root.rglob("*.omni"):
        if ".git" in p.parts:
            continue
        stores.append(str(p.relative_to(repo_root)))
    if len(stores) > 1:
        if canonical_store:
            extras = [s for s in stores if s != canonical_store]
            if extras:
                return [f"Single-canon violation: found non-canonical .omni stores {extras} alongside {canonical_store}"]
        else:
            return [f"Single-canon violation: found multiple .omni stores {stores}"]
    return []


def check_server_auth(
    *,
    target: str,
    graph: str,
    protected_branch: str = "main",
    bin_path: str = "omnigraph",
) -> list[str]:
    failures: list[str] = []
    try:
        targets = list_targets(bin_path=bin_path)
    except OmniOpsError as exc:
        return [exc.detail]

    if target in targets:
        tcfg = targets[target]
        auth_provider = ((tcfg.get("auth") or {}).get("provider")) or "unknown"
        endpoint = str(tcfg.get("endpoint") or "")
        if auth_provider == "anonymous":
            failures.append(
                f"Auth guardrail: target {target!r} uses anonymous auth; enable bearer token + Cedar policy before pipeline writes"
            )
        if auth_provider == "token" and endpoint.lower().startswith("http://"):
            failures.append(
                f"TLS guardrail: target {target!r} uses provider='token' with insecure endpoint={endpoint!r}; "
                "Omnigraph 0.17+ requires https:// + transport.tls.ca.file (front loopback servers with local_tls_gateway.py)"
            )

    try:
        acc = check_access(target=target, graph=graph, branch=protected_branch, bin_path=bin_path)
    except OmniOpsError as exc:
        failures.append(exc.detail)
        return failures

    actor = acc.get("actor_id") or acc.get("actor")
    allowed = set(acc.get("actions") or acc.get("allowed") or []) | set(acc.get("graph_wide") or [])
    if not actor or actor == "anonymous":
        failures.append(f"Auth guardrail: access returned unauthenticated actor={actor!r} on {target!r}")
    forbidden = {"change", "branch_merge", "schema_apply"} & allowed
    if forbidden:
        failures.append(
            f"Branch guardrail: actor {actor!r} holds {sorted(forbidden)} on protected branch {protected_branch!r}; "
            "pipeline actor must only write to unprotected review branches"
        )
    return failures


def run_preflight(
    *,
    repo_root: Path,
    schema_path: Path | None = None,
    queries_dir: Path | None = None,
    config_dir: Path | None = None,
    derived_dirs: Sequence[str] = (".derived",),
    out_dir: Path | None = None,
    single_canon: bool = False,
    canonical_store: str = "",
    require_auth: bool = False,
    target: str = "",
    graph: str = "",
    protected_branch: str = "main",
    strict_version: bool = False,
    bin_path: str = "omnigraph",
) -> dict[str, Any]:
    failures: list[str] = []
    warnings: list[str] = []

    cli_ver = detect_cli_version(bin_path=bin_path)
    srv_ver = detect_server_version()
    if cli_ver.triple > TESTED_MAX_VERSION:
        msg = (
            f"Installed omnigraph {cli_ver.major}.{cli_ver.minor}.{cli_ver.patch} is newer than "
            f"tested {'.'.join(map(str, TESTED_MAX_VERSION))}; run `omnigraph skill show` for CLI updates."
        )
        if strict_version:
            failures.append(msg)
        else:
            warnings.append(msg)

    failures.extend(check_derived_isolation(repo_root, derived_dirs, out_dir))
    failures.extend(
        check_schema_and_cluster(
            schema_path=schema_path,
            queries_dir=queries_dir,
            config_dir=config_dir,
            bin_path=bin_path,
        )
    )
    if single_canon:
        failures.extend(check_single_canon(repo_root, canonical_store))
    if require_auth:
        if not target or not graph:
            failures.append("--require-auth requires both --target and --graph")
        else:
            failures.extend(
                check_server_auth(
                    target=target,
                    graph=graph,
                    protected_branch=protected_branch,
                    bin_path=bin_path,
                )
            )

    return {
        "status": "PASS" if not failures else "FAIL",
        "cli_version": cli_ver.raw,
        "server_version": srv_ver.raw if srv_ver else None,
        "repo_root": str(repo_root),
        "warnings": warnings,
        "failures": failures,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Fail-closed Stage 0 Omnigraph pre-flight gate.")
    parser.add_argument("--repo-root", default=".")
    parser.add_argument("--schema", default="", help="Optional schema.pg path (default: <repo-root>/schema.pg if exists)")
    parser.add_argument("--queries-dir", default="", help="Optional queries/ dir (default: <repo-root>/queries if exists)")
    parser.add_argument("--config-dir", default="", help="Optional directory containing cluster.yaml")
    parser.add_argument("--derived-dir", action="append", default=[".derived"], help="Derived dir required in .gitignore")
    parser.add_argument("--out-dir", default="")
    parser.add_argument("--single-canon", action="store_true")
    parser.add_argument("--canonical-store", default="")
    parser.add_argument("--require-auth", action="store_true")
    parser.add_argument("--target", default="")
    parser.add_argument("--graph", default="")
    parser.add_argument("--protected-branch", default="main")
    parser.add_argument("--strict-version", action="store_true")
    args = parser.parse_args(argv)

    try:
        root = Path(args.repo_root).resolve()
        schema_p = Path(args.schema) if args.schema else (root / "schema.pg" if (root / "schema.pg").exists() else None)
        queries_p = Path(args.queries_dir) if args.queries_dir else (root / "queries" if (root / "queries").exists() else None)
        config_p = Path(args.config_dir) if args.config_dir else (root if (root / "cluster.yaml").exists() else None)

        report = run_preflight(
            repo_root=root,
            schema_path=schema_p,
            queries_dir=queries_p,
            config_dir=config_p,
            derived_dirs=args.derived_dir,
            out_dir=Path(args.out_dir) if args.out_dir else None,
            single_canon=args.single_canon,
            canonical_store=args.canonical_store,
            require_auth=args.require_auth,
            target=args.target,
            graph=args.graph,
            protected_branch=args.protected_branch,
            strict_version=args.strict_version,
        )
        print(json.dumps(report, indent=2))
        return 0 if report["status"] == "PASS" else EXIT_PREFLIGHT
    except OmniOpsError as exc:
        print(json.dumps({"status": "FAIL", "error": exc.detail}, indent=2))
        return exc.exit_code


if __name__ == "__main__":
    sys.exit(main())
