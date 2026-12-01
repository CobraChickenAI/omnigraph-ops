"""Version-aware bridge around the `omnigraph` and `omnigraph-server` CLIs."""

from __future__ import annotations

import json
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from omnigraph_ops.errors import EXIT_LOAD, EXIT_PREFLIGHT, OmniOpsError

VERSION_RE = re.compile(r"(?:omnigraph(?:-server)?)\s+(\d+)\.(\d+)\.(\d+)([^\s]*)")
INTERNAL_SCHEMA_RE = re.compile(r"internal-schema\s+(\d+)")
HTTP_CONTRACT_RE = re.compile(r"http-contract\s+([0-9.]+)")
TESTED_MAX_VERSION = (0, 17, 1)


@dataclass(frozen=True)
class VersionInfo:
    raw: str
    major: int
    minor: int
    patch: int
    prerelease: str
    internal_schema: int | None
    http_contract: str | None

    @property
    def triple(self) -> tuple[int, int, int]:
        return (self.major, self.minor, self.patch)


def parse_json_tail(raw: str) -> dict[str, Any]:
    """Extract the JSON object emitted on stdout after any CLI preamble lines."""
    idx = raw.find("{")
    if idx < 0:
        raise OmniOpsError(f"No JSON object found in CLI output: {raw[:300]}", EXIT_PREFLIGHT)
    parsed = json.loads(raw[idx:])
    if not isinstance(parsed, dict):
        raise OmniOpsError(f"Expected JSON object, got {type(parsed).__name__}", EXIT_PREFLIGHT)
    return parsed


def _parse_version_text(text: str) -> VersionInfo:
    m = VERSION_RE.search(text)
    if not m:
        raise OmniOpsError(f"Unrecognized version output: {text.strip()[:200]}", EXIT_PREFLIGHT)
    m_schema = INTERNAL_SCHEMA_RE.search(text)
    m_http = HTTP_CONTRACT_RE.search(text)
    return VersionInfo(
        raw=text.strip(),
        major=int(m.group(1)),
        minor=int(m.group(2)),
        patch=int(m.group(3)),
        prerelease=m.group(4) or "",
        internal_schema=int(m_schema.group(1)) if m_schema else None,
        http_contract=m_http.group(1) if m_http else None,
    )


def detect_cli_version(bin_path: str = "omnigraph") -> VersionInfo:
    proc = subprocess.run([bin_path, "version"], capture_output=True, text=True)
    if proc.returncode != 0:
        raise OmniOpsError(
            f"`{bin_path} version` failed (exit {proc.returncode}): {(proc.stderr or proc.stdout).strip()}",
            EXIT_PREFLIGHT,
        )
    return _parse_version_text(proc.stdout)


def detect_server_version(bin_path: str = "omnigraph-server") -> VersionInfo | None:
    """Return server version on 0.17+ (#1549), or None on 0.16 where `--version` is unsupported."""
    proc = subprocess.run([bin_path, "--version"], capture_output=True, text=True)
    if proc.returncode != 0:
        return None
    try:
        return _parse_version_text(proc.stdout)
    except OmniOpsError:
        return None


def is_local_direct_target(target: str) -> bool:
    return (
        target.startswith("file://")
        or target.startswith("./")
        or target.startswith("../")
        or target.startswith("/")
        or Path(target).exists()
    )


def run_query(
    *,
    target: str,
    qname: str,
    qfile: str | None = None,
    params: dict[str, Any] | None = None,
    graph: str = "",
    branch: str = "main",
    actor: str = "",
    bin_path: str = "omnigraph",
) -> dict[str, Any]:
    """Execute a read `.gq` query; avoids `--as` on direct targets (`query does not accept --as`)."""
    cmd = [bin_path, "query", qname, "--target", target, "--branch", branch, "--json"]
    if qfile:
        cmd.extend(["--query", qfile])
    if graph:
        cmd.extend(["--graph", graph])
    if actor and not is_local_direct_target(target):
        cmd.extend(["--as", actor])
    if params:
        cmd.extend(["--params", json.dumps(params)])
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        raise OmniOpsError(
            f"Query {qname!r} failed (exit {proc.returncode}): {(proc.stdout + proc.stderr).strip()[-500:]}",
            EXIT_PREFLIGHT,
        )
    return parse_json_tail(proc.stdout)


def open_export_stream(
    *,
    target: str,
    branch: str = "main",
    graph: str = "",
    bin_path: str = "omnigraph",
) -> subprocess.Popen[str]:
    """Stream `omnigraph export` line-by-line (omitting `--as` on direct targets)."""
    cmd = [bin_path, "export", "--target", target, "--branch", branch]
    if graph:
        cmd.extend(["--graph", graph])
    return subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, bufsize=1)


def cluster_status(target: str, bin_path: str = "omnigraph") -> dict[str, Any]:
    proc = subprocess.run(
        [bin_path, "cluster", "status", "--target", target, "--json"],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise OmniOpsError(
            f"omnigraph cluster status failed (exit {proc.returncode}): {(proc.stderr or proc.stdout).strip()[-400:]}",
            EXIT_LOAD,
        )
    return parse_json_tail(proc.stdout)


def cluster_force_unlock(target: str, lock_id: str, bin_path: str = "omnigraph") -> None:
    proc = subprocess.run(
        [bin_path, "cluster", "force-unlock", lock_id, "--target", target, "--yes", "--json"],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise OmniOpsError(
            f"omnigraph cluster force-unlock {lock_id} failed (exit {proc.returncode}): "
            f"{(proc.stderr or proc.stdout).strip()[-400:]}",
            EXIT_LOAD,
        )
    after = cluster_status(target, bin_path=bin_path)
    if after.get("lock_id"):
        raise OmniOpsError(
            f"Cluster lock remained held after force-unlock: {after.get('lock_id')}",
            EXIT_LOAD,
        )


def cluster_apply(
    *,
    target: str,
    config_dir: Path | None = None,
    deployment_id: str = "",
    actor: str = "",
    writers_stopped: bool = False,
    yes: bool = False,
    bin_path: str = "omnigraph",
) -> dict[str, Any]:
    """Run `omnigraph cluster apply`; rejects `--config` + `--writers-stopped` (CLI exit 64)."""
    if config_dir is not None and writers_stopped:
        raise OmniOpsError(
            "omnigraph cluster apply rejects --writers-stopped when --config is supplied (exit 64); omit --writers-stopped.",
            EXIT_PREFLIGHT,
        )
    cmd = [bin_path, "cluster", "apply", "--target", target, "--json"]
    if config_dir is not None:
        cmd.extend(["--config", str(config_dir)])
    if deployment_id:
        cmd.extend(["--deployment-id", deployment_id])
    if actor:
        cmd.extend(["--as", actor])
    if writers_stopped:
        cmd.append("--writers-stopped")
    if yes:
        cmd.append("--yes")
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        raise OmniOpsError(
            f"omnigraph cluster apply failed (exit {proc.returncode}): {(proc.stderr or proc.stdout).strip()[-500:]}",
            EXIT_LOAD,
        )
    return parse_json_tail(proc.stdout)


def list_targets(bin_path: str = "omnigraph") -> dict[str, Any]:
    proc = subprocess.run([bin_path, "target", "list", "--json"], capture_output=True, text=True)
    if proc.returncode != 0:
        raise OmniOpsError(
            f"omnigraph target list failed: {(proc.stdout + proc.stderr).strip()[-400:]}",
            EXIT_PREFLIGHT,
        )
    return parse_json_tail(proc.stdout)


def check_access(
    *,
    target: str,
    graph: str,
    branch: str = "main",
    actor: str = "",
    bin_path: str = "omnigraph",
) -> dict[str, Any]:
    cmd = [bin_path, "access", "--target", target, "--graph", graph, "--branch", branch, "--json"]
    if actor:
        cmd.extend(["--as", actor])
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        raise OmniOpsError(
            f"omnigraph access failed on {target!r} ({branch}): {(proc.stdout + proc.stderr).strip()[-400:]}",
            EXIT_PREFLIGHT,
        )
    return parse_json_tail(proc.stdout)
