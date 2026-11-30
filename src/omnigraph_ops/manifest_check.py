"""Swappable source manifest & coverage contract validator + catalog deduper."""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from pathlib import Path
from typing import Any

from omnigraph_ops.config_io import load_yaml_or_json
from omnigraph_ops.errors import EXIT_MANIFEST, OmniOpsError

REQUIRED_MANIFEST_FIELDS = (
    "slug",
    "title",
    "source_system",
    "source_native_id",
    "content_sha256",
    "archive_path",
    "ingest_batch_id",
    "ingest_date",
    "original_date_source",
)
VALID_RESOLUTIONS = {"new", "updated", "hash_alias", "already_present"}


def load_existing_catalog(jsonl_path: Path | None) -> dict[str, dict[Any, dict[str, Any]]]:
    """Load existing identity catalog from a graph export JSONL or prior manifest.jsonl."""
    by_native_key: dict[tuple[str, str], dict[str, Any]] = {}
    by_sha256: dict[str, dict[str, Any]] = {}
    if jsonl_path is None or not jsonl_path.exists():
        return {"by_native_key": by_native_key, "by_sha256": by_sha256}

    for ln in jsonl_path.read_text(encoding="utf-8").splitlines():
        stripped = ln.strip()
        if not stripped:
            continue
        obj = json.loads(stripped)
        if isinstance(obj.get("data"), dict) and "source_system" in obj["data"]:
            d = obj["data"]
        elif "source_system" in obj and "source_native_id" in obj:
            d = obj
        else:
            continue

        ssys = d.get("source_system")
        snid = d.get("source_native_id")
        sha = d.get("content_sha256")
        if ssys and snid:
            by_native_key[(str(ssys), str(snid))] = d
        for alt in d.get("alternate_native_ids") or []:
            if ssys and alt:
                by_native_key[(str(ssys), str(alt))] = d
        if sha:
            by_sha256.setdefault(str(sha), d)

    return {"by_native_key": by_native_key, "by_sha256": by_sha256}


def classify_against_catalog(
    source_system: str,
    native_id: str,
    sha256: str,
    catalog: dict[str, dict[Any, dict[str, Any]]],
) -> tuple[str, str | None]:
    """Classify incoming source record as already_present, hash_alias, updated, or new."""
    existing = catalog["by_native_key"].get((source_system, native_id))
    if existing is not None:
        slug = str(existing.get("slug") or "") or None
        if existing.get("content_sha256") == sha256:
            return "already_present", slug
        return "updated", slug

    by_hash = catalog["by_sha256"].get(sha256)
    if by_hash is not None:
        return "hash_alias", str(by_hash.get("slug") or "") or None

    return "new", None


def validate_manifest_and_coverage(
    *,
    manifest_path: Path,
    coverage_path: Path,
    sources_config_path: Path | None = None,
    spike_threshold: float = 0.10,
    min_spike_docs: int = 20,
) -> dict[str, Any]:
    failures: list[str] = []

    if not manifest_path.exists():
        raise OmniOpsError(f"Manifest not found: {manifest_path}", EXIT_MANIFEST)
    if not coverage_path.exists():
        raise OmniOpsError(f"Coverage report not found: {coverage_path}", EXIT_MANIFEST)

    cov = json.loads(coverage_path.read_text(encoding="utf-8"))
    reported = cov.get("sources")
    if not isinstance(reported, dict):
        failures.append("coverage.json missing 'sources' mapping")
        reported = {}

    if sources_config_path is not None:
        cfg = load_yaml_or_json(sources_config_path)
        declared = cfg.get("declared_sources") or {}
        for src_name, src_cfg in declared.items():
            if isinstance(src_cfg, dict) and not src_cfg.get("enabled", True):
                continue
            if src_name not in reported:
                failures.append(f"Coverage: declared source {src_name!r} missing from coverage.json")

    for src_name, row in reported.items():
        if not isinstance(row, dict):
            failures.append(f"Coverage: source {src_name!r} entry must be an object")
            continue
        fields = ("seen", "accepted", "rejected", "already_present", "failed")
        if not all(isinstance(row.get(f), int) and row[f] >= 0 for f in fields):
            failures.append(f"Coverage: source {src_name!r} missing valid non-negative integer counts")
            continue
        total = row["accepted"] + row["rejected"] + row["already_present"] + row["failed"]
        if row["seen"] != total:
            failures.append(f"Coverage: source {src_name!r} seen={row['seen']} != sum={total}")
        if row["failed"] > 0:
            failures.append(f"Coverage: source {src_name!r} reported failed={row['failed']}")
        if (row["accepted"] + row["already_present"]) == 0 and not str(row.get("zero_reason") or "").strip():
            failures.append(f"Coverage: source {src_name!r} yielded 0 accepted/already_present without zero_reason")

    records = 0
    seen_hashes: dict[str, list[str]] = {}
    non_pack_dates: list[str] = []

    for lineno, ln in enumerate(manifest_path.read_text(encoding="utf-8").splitlines(), start=1):
        if not ln.strip():
            continue
        rec = json.loads(ln)
        records += 1
        slug = str(rec.get("slug") or f"line-{lineno}")

        missing = [f for f in REQUIRED_MANIFEST_FIELDS if not rec.get(f)]
        if not rec.get("original_date") and not rec.get("original_date_unknown_reason"):
            missing.append("original_date|original_date_unknown_reason")
        if missing:
            failures.append(f"Manifest {slug}: missing provenance fields {missing}")

        res = rec.get("resolution")
        if res not in VALID_RESOLUTIONS:
            failures.append(f"Manifest {slug}: invalid resolution={res!r}")

        ods = rec.get("original_date_source")
        if rec.get("ingest_date") and rec.get("date_last_active") == rec.get("ingest_date"):
            if rec.get("original_date") != rec.get("date_last_active") and ods != "export_pack":
                failures.append(f"Manifest {slug}: ingest_date masquerading as date_last_active")

        if ods != "export_pack" and rec.get("date_last_active"):
            non_pack_dates.append(str(rec["date_last_active"]))

        sha = rec.get("content_sha256")
        if sha and res != "hash_alias":
            seen_hashes.setdefault(str(sha), []).append(slug)

    dup_hashes = {h: sl for h, sl in seen_hashes.items() if len(sl) > 1}
    if dup_hashes:
        failures.append(f"Manifest duplicate content_sha256 without resolution='hash_alias': {list(dup_hashes.values())[:5]}")

    if len(non_pack_dates) >= min_spike_docs:
        top_day, top_cnt = Counter(non_pack_dates).most_common(1)[0]
        share = top_cnt / len(non_pack_dates)
        if share > spike_threshold:
            failures.append(
                f"Manifest date spike: {top_day} holds {top_cnt}/{len(non_pack_dates)} ({share:.1%}) non-export_pack dates"
            )

    return {
        "status": "PASS" if not failures else "FAIL",
        "records": records,
        "sources_checked": len(reported),
        "failures": failures,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate swappable source manifest.jsonl and coverage.json.")
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--coverage", required=True)
    parser.add_argument("--sources-config", default="", help="Optional YAML/JSON declaring enabled sources")
    parser.add_argument("--spike-threshold", type=float, default=0.10)
    args = parser.parse_args(argv)

    try:
        report = validate_manifest_and_coverage(
            manifest_path=Path(args.manifest),
            coverage_path=Path(args.coverage),
            sources_config_path=Path(args.sources_config) if args.sources_config else None,
            spike_threshold=args.spike_threshold,
        )
        print(json.dumps(report, indent=2))
        return 0 if report["status"] == "PASS" else EXIT_MANIFEST
    except OmniOpsError as exc:
        print(json.dumps({"status": "FAIL", "error": exc.detail}, indent=2))
        return exc.exit_code


if __name__ == "__main__":
    sys.exit(main())
