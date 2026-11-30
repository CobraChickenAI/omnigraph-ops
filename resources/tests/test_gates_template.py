#!/usr/bin/env python3
"""Template proving positive pass, R8 idempotency, and fail-closed negative gates."""

from __future__ import annotations

import copy
import json
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any


def run_verify(
    workdir: Path,
    schema_path: Path,
    rows: list[dict[str, Any]],
    *,
    snapshot_out: Path | None = None,
    prev_snapshot: Path | None = None,
    extra_args: list[str] | None = None,
) -> subprocess.CompletedProcess[str]:
    export_path = workdir / "export.jsonl"
    export_path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
    cmd = [
        sys.executable,
        "-m",
        "omnigraph_ops.cli",
        "verify",
        "--schema",
        str(schema_path),
        "--export-jsonl",
        str(export_path),
        "--skip-queries",
        "--default-hygiene",
    ]
    if snapshot_out is not None:
        cmd.extend(["--snapshot-out", str(snapshot_out)])
    if prev_snapshot is not None:
        cmd.extend(["--prev-snapshot-json", str(prev_snapshot)])
    if extra_args:
        cmd.extend(extra_args)
    return subprocess.run(cmd, capture_output=True, text=True)


def run_suite(
    schema_path: Path,
    valid_rows: list[dict[str, Any]],
    negative_cases: list[tuple[str, Callable[[list[dict[str, Any]]], None], str]],
) -> int:
    tmp_root = Path(tempfile.mkdtemp(prefix="omnigraph_ops_gates_"))
    try:
        snap = tmp_root / "snapshot.json"
        pos = run_verify(tmp_root / "pos", schema_path, valid_rows, snapshot_out=snap)
        if pos.returncode != 0:
            print("FAIL positive control:", pos.stdout, pos.stderr)
            return 1

        rerun = run_verify(tmp_root / "rerun", schema_path, valid_rows, prev_snapshot=snap)
        if rerun.returncode != 0:
            print("FAIL R8 idempotency rerun:", rerun.stdout, rerun.stderr)
            return 1

        for name, mutator, expected_tag in negative_cases:
            cdir = tmp_root / name
            cdir.mkdir(parents=True, exist_ok=True)
            rows = copy.deepcopy(valid_rows)
            mutator(rows)
            res = run_verify(cdir, schema_path, rows)
            if res.returncode == 0 or expected_tag not in res.stdout:
                print(f"FAIL negative case {name!r}: rc={res.returncode} out={res.stdout}")
                return 1
        return 0
    finally:
        shutil.rmtree(tmp_root, ignore_errors=True)
