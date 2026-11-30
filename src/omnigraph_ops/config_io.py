"""Configuration, atomic file writes, and SHA-256 helpers."""

from __future__ import annotations

import hashlib
import json
import os
import re
from pathlib import Path
from typing import Any


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp_path.write_text(text, encoding="utf-8")
    os.replace(tmp_path, path)


def atomic_write_json(path: Path, payload: Any, *, indent: int | None = 2) -> None:
    text = json.dumps(payload, indent=indent, ensure_ascii=False)
    if indent is not None:
        text += "\n"
    atomic_write_text(path, text)


def _strip_yaml_comment(line: str) -> str:
    in_single = False
    in_double = False
    escaped = False
    for idx, ch in enumerate(line):
        if escaped:
            escaped = False
            continue
        if ch == "\\" and in_double:
            escaped = True
            continue
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif ch == "#" and not in_single and not in_double:
            if idx == 0 or line[idx - 1].isspace():
                return line[:idx]
    return line


def _parse_scalar(token: str) -> Any:
    s = token.strip()
    if not s:
        return ""
    if s in ("null", "~"):
        return None
    if s == "true":
        return True
    if s == "false":
        return False
    if (s.startswith('"') and s.endswith('"')) or (s.startswith("'") and s.endswith("'")):
        if s.startswith('"'):
            try:
                return json.loads(s)
            except json.JSONDecodeError:
                return s[1:-1]
        return s[1:-1]
    if s.startswith("[") and s.endswith("]"):
        inner = s[1:-1].strip()
        if not inner:
            return []
        return [_parse_scalar(part) for part in _split_inline(inner)]
    if s.startswith("{") and s.endswith("}"):
        inner = s[1:-1].strip()
        if not inner:
            return {}
        out: dict[str, Any] = {}
        for part in _split_inline(inner):
            if ":" not in part:
                raise ValueError(f"Invalid inline mapping entry: {part!r}")
            k, v = part.split(":", 1)
            out[str(_parse_scalar(k.strip()))] = _parse_scalar(v.strip())
        return out
    if re.fullmatch(r"-?\d+", s):
        return int(s)
    if re.fullmatch(r"-?\d+\.\d+", s):
        return float(s)
    return s


def _split_inline(raw: str) -> list[str]:
    parts: list[str] = []
    buf: list[str] = []
    depth = 0
    in_single = False
    in_double = False
    escaped = False
    for ch in raw:
        if escaped:
            buf.append(ch)
            escaped = False
            continue
        if ch == "\\" and in_double:
            buf.append(ch)
            escaped = True
            continue
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif not in_single and not in_double:
            if ch in "[{":
                depth += 1
            elif ch in "]}":
                depth -= 1
            elif ch == "," and depth == 0:
                parts.append("".join(buf).strip())
                buf.clear()
                continue
        buf.append(ch)
    tail = "".join(buf).strip()
    if tail:
        parts.append(tail)
    return parts


def _parse_simple_yaml(raw: str) -> dict[str, Any]:
    """Minimal indentation-based YAML parser for cluster/policy/alias files without PyYAML."""
    tokens: list[tuple[int, str]] = []
    for raw_line in raw.splitlines():
        cleaned = _strip_yaml_comment(raw_line).rstrip()
        if not cleaned.strip():
            continue
        indent = len(cleaned) - len(cleaned.lstrip(" "))
        tokens.append((indent, cleaned.strip()))

    if not tokens:
        return {}

    def parse_block(idx: int, min_indent: int) -> tuple[Any, int]:
        if idx >= len(tokens):
            return {}, idx
        indent, first = tokens[idx]
        if first.startswith("- ") or first == "-":
            items: list[Any] = []
            while idx < len(tokens):
                cur_ind, cur_txt = tokens[idx]
                if cur_ind < min_indent or not (cur_txt.startswith("- ") or cur_txt == "-"):
                    break
                if cur_ind > indent and items:
                    break
                rest = cur_txt[1:].strip() if cur_txt == "-" else cur_txt[2:].strip()
                idx += 1
                if not rest:
                    val, idx = parse_block(idx, cur_ind + 1)
                    items.append(val)
                elif ":" in rest and not rest.startswith(('"', "'", "{", "[")):
                    key, val_part = rest.split(":", 1)
                    entry: dict[str, Any] = {}
                    key_s = str(_parse_scalar(key.strip()))
                    val_str = val_part.strip()
                    if val_str:
                        entry[key_s] = _parse_scalar(val_str)
                    else:
                        nested, idx = parse_block(idx, cur_ind + 2)
                        entry[key_s] = nested
                    if idx < len(tokens) and tokens[idx][0] >= cur_ind + 2:
                        more, idx = parse_block(idx, cur_ind + 2)
                        if isinstance(more, dict):
                            entry.update(more)
                    items.append(entry)
                else:
                    items.append(_parse_scalar(rest))
            return items, idx

        mapping: dict[str, Any] = {}
        while idx < len(tokens):
            cur_ind, cur_txt = tokens[idx]
            if cur_ind < min_indent or cur_txt.startswith("- "):
                break
            if ":" not in cur_txt:
                raise ValueError(f"Expected key: value in YAML line: {cur_txt!r}")
            key_raw, val_raw = cur_txt.split(":", 1)
            key = str(_parse_scalar(key_raw.strip()))
            val_str = val_raw.strip()
            idx += 1
            if val_str:
                mapping[key] = _parse_scalar(val_str)
            else:
                if idx < len(tokens) and tokens[idx][0] > cur_ind:
                    nested, idx = parse_block(idx, cur_ind + 1)
                    mapping[key] = nested
                else:
                    mapping[key] = {}
        return mapping, idx

    parsed, _ = parse_block(0, tokens[0][0])
    if not isinstance(parsed, dict):
        raise ValueError("YAML root must be a mapping")
    return parsed


def load_yaml_or_json(path: str | Path) -> dict[str, Any]:
    """Load JSON, PyYAML (if installed), or standard indented YAML cleanly."""
    p = Path(path)
    raw = p.read_text(encoding="utf-8")
    try:
        loaded = json.loads(raw)
        if not isinstance(loaded, dict):
            raise ValueError(f"{p} did not parse to a mapping")
        return loaded
    except json.JSONDecodeError:
        pass

    try:
        import yaml  # type: ignore[import-untyped]

        loaded_yaml = yaml.safe_load(raw)
        if not isinstance(loaded_yaml, dict):
            raise ValueError(f"{p} did not parse to a mapping")
        return loaded_yaml
    except ImportError:
        return _parse_simple_yaml(raw)
