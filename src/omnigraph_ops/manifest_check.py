"""Swappable source manifest & coverage contract validator + catalog deduper."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from collections import Counter
from collections.abc import Sequence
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

TRAILING_ID_SUFFIX_RE = re.compile(r"__[A-Za-z0-9_-]{6,16}!?$")
THIRD_PARTY_COPYRIGHT_RE = re.compile(
    r"(?:©|\(c\)|copyright)\s*20\d{2}\b[^\n]{0,120}\ball rights reserved\b",
    re.IGNORECASE,
)


def normalize_doc_stem(name_or_path: str) -> str:
    """Normalize a filename, title, or archive_path into a comparable kebab-case stem."""
    base = os.path.basename(str(name_or_path or "").strip())
    stem = re.sub(r"\.(?:md|markdown|txt|text|pdf|docx|html|htm)$", "", base, flags=re.IGNORECASE)
    stem = TRAILING_ID_SUFFIX_RE.sub("", stem)
    stem = re.sub(r"[-_]pdf$", "", stem, flags=re.IGNORECASE)
    return re.sub(r"[^a-z0-9]+", "-", stem.lower()).strip("-")


def load_third_party_overrides(overrides_path: Path | None) -> tuple[set[str], set[str]]:
    """Load exact archive_paths and normalized stems designated as third_party_ref."""
    reclassify_paths: set[str] = set()
    reclassify_stems: set[str] = set()
    if overrides_path is None or not overrides_path.is_file():
        return reclassify_paths, reclassify_stems
    raw = json.loads(overrides_path.read_text(encoding="utf-8"))
    for entry in raw.get("reclassify_third_party_ref") or []:
        if isinstance(entry, dict) and entry.get("archive_path"):
            ap = str(entry["archive_path"])
            reclassify_paths.add(ap)
            st = normalize_doc_stem(ap)
            if st:
                reclassify_stems.add(st)
    for stem in raw.get("reclassify_third_party_ref_stems") or []:
        st = normalize_doc_stem(str(stem))
        if st:
            reclassify_stems.add(st)
    return reclassify_paths, reclassify_stems


def detect_third_party_copyright_header(
    text: str,
    *,
    own_markers: Sequence[str] = (),
) -> str | None:
    """Detect an external copyright header inside the first 2,000 chars of a document."""
    head = str(text or "")[:2000]
    m = THIRD_PARTY_COPYRIGHT_RE.search(head)
    if not m:
        return None
    if own_markers:
        first_window = str(text or "")[:3000].lower()
        if any(mk.lower() in first_window for mk in own_markers if mk):
            return None
    return m.group(0).strip()


def matching_third_party_slug(
    catalog: dict[str, dict[Any, dict[str, Any]]],
    *candidates: str,
) -> str | None:
    """Return an existing catalog `third_party_ref` slug when any candidate shares its normalized stem."""
    cand_stems = {normalize_doc_stem(c) for c in candidates if c and normalize_doc_stem(c)}
    if not cand_stems:
        return None
    seen_records: list[dict[str, Any]] = []
    for bucket in ("by_slug", "by_native_key", "by_archive_path"):
        seen_records.extend((catalog.get(bucket) or {}).values())
    for rec in seen_records:
        if rec.get("ownership") != "third_party_ref":
            continue
        rec_stems = {
            normalize_doc_stem(str(rec.get("title") or "")),
            normalize_doc_stem(str(rec.get("archive_path") or "")),
        }
        rec_stems.discard("")
        if cand_stems & rec_stems:
            return str(rec.get("slug") or "") or None
    return None


def load_existing_catalog(jsonl_path: Path | None) -> dict[str, dict[Any, dict[str, Any]]]:
    """Load existing identity catalog from a graph export JSONL or prior manifest.jsonl."""
    by_native_key: dict[tuple[str, str], dict[str, Any]] = {}
    by_sha256: dict[str, dict[str, Any]] = {}
    by_slug: dict[str, dict[str, Any]] = {}
    by_archive_path: dict[str, dict[str, Any]] = {}
    if jsonl_path is None or not jsonl_path.exists():
        return {
            "by_native_key": by_native_key,
            "by_sha256": by_sha256,
            "by_slug": by_slug,
            "by_archive_path": by_archive_path,
        }

    for ln in jsonl_path.read_text(encoding="utf-8").splitlines():
        stripped = ln.strip()
        if not stripped:
            continue
        obj = json.loads(stripped)
        if isinstance(obj.get("data"), dict) and (
            "source_system" in obj["data"] or "slug" in obj["data"]
        ):
            d = obj["data"]
        elif "source_system" in obj and "source_native_id" in obj:
            d = obj
        else:
            continue

        ssys = d.get("source_system")
        snid = d.get("source_native_id")
        sha = d.get("content_sha256")
        slug = d.get("slug")
        apath = d.get("archive_path")
        if ssys and snid:
            by_native_key[(str(ssys), str(snid))] = d
        for alt in d.get("alternate_native_ids") or []:
            if ssys and alt:
                by_native_key[(str(ssys), str(alt))] = d
        if sha:
            by_sha256.setdefault(str(sha), d)
        if slug:
            by_slug[str(slug)] = d
        if apath:
            by_archive_path[str(apath)] = d

    return {
        "by_native_key": by_native_key,
        "by_sha256": by_sha256,
        "by_slug": by_slug,
        "by_archive_path": by_archive_path,
    }


def is_third_party_candidate(
    *,
    archive_path: str = "",
    title: str = "",
    text: str = "",
    third_party_paths: Sequence[str] | set[str] = (),
    third_party_stems: Sequence[str] | set[str] = (),
    own_markers: Sequence[str] = (),
) -> bool:
    """Return True if a candidate matches an override path/stem or third-party copyright notice."""
    if archive_path and archive_path in third_party_paths:
        return True
    stems = {s for s in (normalize_doc_stem(archive_path), normalize_doc_stem(title)) if s}
    if stems & set(third_party_stems):
        return True
    return detect_third_party_copyright_header(text, own_markers=own_markers) is not None


def classify_against_catalog(
    source_system: str,
    native_id: str,
    sha256: str,
    catalog: dict[str, dict[Any, dict[str, Any]]],
    *,
    candidate_slug: str = "",
    archive_path: str = "",
    title: str = "",
    text: str = "",
    third_party_paths: Sequence[str] | set[str] = (),
    third_party_stems: Sequence[str] | set[str] = (),
    own_markers: Sequence[str] = (),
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

    if archive_path:
        by_path = (catalog.get("by_archive_path") or {}).get(archive_path)
        if by_path is not None:
            slug = str(by_path.get("slug") or "") or None
            if by_path.get("content_sha256") == sha256:
                return "already_present", slug
            return "updated", slug

    if candidate_slug:
        by_sl = (catalog.get("by_slug") or {}).get(candidate_slug)
        if by_sl is not None:
            slug = str(by_sl.get("slug") or "") or None
            if by_sl.get("content_sha256") == sha256:
                return "already_present", slug
            return "updated", slug

    if is_third_party_candidate(
        archive_path=archive_path,
        title=title,
        text=text,
        third_party_paths=third_party_paths,
        third_party_stems=third_party_stems,
        own_markers=own_markers,
    ):
        tp_slug = matching_third_party_slug(catalog, archive_path, title)
        if tp_slug is not None:
            return "already_present", tp_slug

    return "new", None


def validate_manifest_and_coverage(
    *,
    manifest_path: Path,
    coverage_path: Path,
    sources_config_path: Path | None = None,
    third_party_overrides_path: Path | None = None,
    spike_threshold: float = 0.10,
    min_spike_docs: int = 20,
) -> dict[str, Any]:
    failures: list[str] = []

    if not manifest_path.exists():
        raise OmniOpsError(f"Manifest not found: {manifest_path}", EXIT_MANIFEST)
    if not coverage_path.exists():
        raise OmniOpsError(f"Coverage report not found: {coverage_path}", EXIT_MANIFEST)

    tp_paths, tp_stems = load_third_party_overrides(third_party_overrides_path)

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

        if (tp_paths or tp_stems) and rec.get("ownership") != "third_party_ref":
            if is_third_party_candidate(
                archive_path=str(rec.get("archive_path") or ""),
                title=str(rec.get("title") or ""),
                third_party_paths=tp_paths,
                third_party_stems=tp_stems,
            ):
                failures.append(
                    f"Manifest {slug}: matched third_party_ref override path/stem without ownership='third_party_ref'"
                )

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
    parser.add_argument("--third-party-overrides", default="", help="Optional JSON rules blocking third_party_ref leaks")
    parser.add_argument("--spike-threshold", type=float, default=0.10)
    args = parser.parse_args(argv)

    try:
        report = validate_manifest_and_coverage(
            manifest_path=Path(args.manifest),
            coverage_path=Path(args.coverage),
            sources_config_path=Path(args.sources_config) if args.sources_config else None,
            third_party_overrides_path=Path(args.third_party_overrides) if args.third_party_overrides else None,
            spike_threshold=args.spike_threshold,
        )
        print(json.dumps(report, indent=2))
        return 0 if report["status"] == "PASS" else EXIT_MANIFEST
    except OmniOpsError as exc:
        print(json.dumps({"status": "FAIL", "error": exc.detail}, indent=2))
        return exc.exit_code


if __name__ == "__main__":
    sys.exit(main())
