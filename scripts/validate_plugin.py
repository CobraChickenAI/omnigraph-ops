#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Strict static verification gate for the omnigraph-ops Antigravity plugin."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

ALLOWED_PLUGIN_KEYS = {
    "name",
    "displayName",
    "version",
    "description",
    "logo",
    "suggestedPrompts",
    "author",
    "homepage",
    "repository",
    "disabled",
}

LINK_RE = re.compile(r"\]\(([^)#]+)(?:#[^)]*)?\)")
KEBAB_RE = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
SECRET_RE = re.compile(
    r"(AKIA[0-9A-Z]{16}|ghp_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----)"
)
DOMAIN_LEAK_RE = re.compile(
    r"(gdrive_cobra" + r"chicken|anser\s+ferox|think\s*wildly|thinking-history|my-thinking-history|"
    + r"schartung@|ideahub|" + r"drive\.google\.com/file)",
    re.IGNORECASE,
)
ORG_IN_CODE_RE = re.compile(r"cobra" + r"chicken", re.IGNORECASE)
HEDGE_RE = re.compile(r"(?:\bTODO\b|\bFIXME\b|\bTBD\b|\bHACK\b|\bXXX\b|//\s*wait\b|//\s*approx\b|\bI think\b|\bprobably\b)", re.IGNORECASE)


def _strip_code_fences(text: str) -> str:
    return re.sub(r"```.*?```", "", text, flags=re.S)


def _parse_frontmatter(text: str) -> tuple[dict[str, str] | None, str]:
    if not text.startswith("---\n"):
        return None, text
    end = text.find("\n---", 4)
    if end == -1:
        return None, text
    raw = text[4:end]
    parsed: dict[str, str] = {}
    lines = raw.splitlines()
    idx = 0
    while idx < len(lines):
        line = lines[idx]
        if line and not line[0].isspace() and ":" in line:
            k, v = line.split(":", 1)
            val = v.strip()
            if val in (">-", "|", ">", "|-"):
                block_lines: list[str] = []
                idx += 1
                while idx < len(lines) and (not lines[idx].strip() or lines[idx][0].isspace()):
                    block_lines.append(lines[idx].strip())
                    idx += 1
                parsed[k.strip()] = " ".join(x for x in block_lines if x)
                continue
            parsed[k.strip()] = val.strip('"').strip("'")
        idx += 1
    return parsed, text[end + 4 :]


def check_links(path: Path, problems: list[str]) -> None:
    text = _strip_code_fences(path.read_text(encoding="utf-8"))
    for raw_target in LINK_RE.findall(text):
        target = raw_target.strip()
        if not target or target.startswith("#") or re.match(r"^[a-zA-Z][a-zA-Z0-9+.-]*:", target):
            continue
        resolved = (path.parent / target).resolve()
        try:
            resolved.relative_to(ROOT)
        except ValueError:
            problems.append(f"{path.relative_to(ROOT)}: relative link {target!r} escapes plugin root")
            continue
        if not resolved.exists():
            problems.append(f"{path.relative_to(ROOT)}: broken relative link {target!r}")


def validate() -> tuple[list[str], list[str]]:
    problems: list[str] = []
    notes: list[str] = []

    pjson_path = ROOT / "plugin.json"
    if not pjson_path.exists():
        problems.append("plugin.json missing at plugin root")
    else:
        try:
            pdata = json.loads(pjson_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            problems.append(f"plugin.json invalid JSON: {exc}")
            pdata = {}

        if isinstance(pdata, dict):
            unknown = set(pdata.keys()) - ALLOWED_PLUGIN_KEYS
            if unknown:
                problems.append(f"plugin.json has unsupported top-level keys: {sorted(unknown)}")
            name = str(pdata.get("name") or "")
            if not KEBAB_RE.match(name):
                problems.append(f"plugin.json name {name!r} must be lowercase kebab-case")
            if not str(pdata.get("description") or "").strip():
                problems.append("plugin.json missing description")
            prompts = pdata.get("suggestedPrompts")
            if not isinstance(prompts, list) or not (1 <= len(prompts) <= 3):
                problems.append("plugin.json suggestedPrompts must contain 1..3 strings")
            logo = pdata.get("logo")
            if logo:
                lpath = ROOT / str(logo)
                if not lpath.exists():
                    problems.append(f"plugin.json logo missing: {logo}")
                elif lpath.suffix == ".svg":
                    try:
                        ET.fromstring(lpath.read_text(encoding="utf-8"))
                    except ET.ParseError as exc:
                        problems.append(f"Invalid SVG logo {logo}: {exc}")

    # Rules file check
    rules_path = ROOT / "rules" / "AGENTS.md"
    if not rules_path.exists():
        problems.append("rules/AGENTS.md missing")
    else:
        rbytes = rules_path.read_bytes()
        if rules_path.read_text(encoding="utf-8").startswith("---\n"):
            problems.append("rules/AGENTS.md must be plain Markdown without YAML frontmatter")
        if len(rbytes) >= 24_000:
            problems.append(f"rules/AGENTS.md exceeds 24,000 byte limit ({len(rbytes)} bytes)")
        elif len(rbytes) > 12_000:
            notes.append(f"rules/AGENTS.md is {len(rbytes)} bytes (>12 KB recommendation)")
        check_links(rules_path, problems)

    # Root AGENTS.md & CLAUDE.md
    if not (ROOT / "AGENTS.md").exists():
        problems.append("Root AGENTS.md missing")
    else:
        check_links(ROOT / "AGENTS.md", problems)
    claude_path = ROOT / "CLAUDE.md"
    if not claude_path.exists() or "@AGENTS.md" not in claude_path.read_text(encoding="utf-8"):
        problems.append("Root CLAUDE.md must exist and include @AGENTS.md")

    # Skills check
    skills_dir = ROOT / "skills"
    skill_dirs = sorted(p for p in skills_dir.iterdir() if p.is_dir()) if skills_dir.exists() else []
    if not skill_dirs:
        problems.append("No skills found under skills/")
    for sdir in skill_dirs:
        sfile = sdir / "SKILL.md"
        if not sfile.exists():
            problems.append(f"skills/{sdir.name}/SKILL.md missing")
            continue
        text = sfile.read_text(encoding="utf-8")
        fm, _ = _parse_frontmatter(text)
        if not fm:
            problems.append(f"skills/{sdir.name}/SKILL.md missing YAML frontmatter")
            continue
        if fm.get("name") != sdir.name:
            problems.append(f"skills/{sdir.name}/SKILL.md frontmatter name {fm.get('name')!r} != dir {sdir.name!r}")
        if not fm.get("description"):
            problems.append(f"skills/{sdir.name}/SKILL.md missing description")
        check_links(sfile, problems)

    # Scripts executable check
    for sc in sorted((ROOT / "scripts").glob("*.py")):
        if not os.access(sc, os.X_OK):
            problems.append(f"scripts/{sc.name} is not executable (chmod +x required)")

    # Link checks across references and README
    for md in list((ROOT / "references").glob("*.md")) + [ROOT / "README.md"]:
        if md.exists():
            check_links(md, problems)

    # Hygiene scan across all tracked/authored files
    code_dirs = [ROOT / "src", ROOT / "scripts", ROOT / "skills", ROOT / "rules", ROOT / "references", ROOT / "resources", ROOT / "tests"]
    meta_files = [ROOT / "plugin.json", ROOT / "README.md", ROOT / "AGENTS.md", ROOT / "CLAUDE.md", ROOT / "pyproject.toml", ROOT / "LICENSE"]
    scan_files: list[tuple[Path, bool]] = [(p, False) for p in meta_files if p.exists()]
    for sd in code_dirs:
        if sd.exists():
            scan_files.extend((p, True) for p in sd.rglob("*") if p.is_file() and "__pycache__" not in p.parts)

    self_path = Path(__file__).resolve()
    for fpath, enforce_org_guard in scan_files:
        if fpath.resolve() == self_path or fpath.suffix in (".svg", ".png", ".lock"):
            continue
        try:
            content = fpath.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        rel = fpath.relative_to(ROOT)
        if SECRET_RE.search(content):
            problems.append(f"{rel}: potential secret pattern matched")
        m_leak = DOMAIN_LEAK_RE.search(content)
        if m_leak is not None:
            problems.append(f"{rel}: personal/domain leak matched ({m_leak.group(0)})")
        if enforce_org_guard:
            m_org = ORG_IN_CODE_RE.search(content)
            if m_org is not None:
                problems.append(f"{rel}: org name leaked into domain-agnostic code/docs ({m_org.group(0)})")
        m_hedge = HEDGE_RE.search(content)
        if m_hedge is not None:
            problems.append(f"{rel}: inline hedge/TODO token matched ({m_hedge.group(0)})")

    # Optional agy CLI validation
    agy = shutil.which("agy")
    if agy:
        proc = subprocess.run([agy, "plugin", "validate", "--strict", str(ROOT)], capture_output=True, text=True)
        if proc.returncode != 0:
            problems.append(f"agy plugin validate --strict failed: {(proc.stdout + proc.stderr).strip()}")
        else:
            notes.append("agy plugin validate --strict passed")

    return problems, notes


def main() -> int:
    problems, notes = validate()
    report = {
        "status": "PASS" if not problems else "FAIL",
        "problems": problems,
        "notes": notes,
    }
    print(json.dumps(report, indent=2))
    return 0 if not problems else 1


if __name__ == "__main__":
    sys.exit(main())
