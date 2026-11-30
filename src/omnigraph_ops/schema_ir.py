"""Single-source-of-truth parser and compiler for Omnigraph `.pg` schemas."""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

from omnigraph_ops.errors import EXIT_PREFLIGHT, OmniOpsError

SCALAR_TYPES = {
    "String",
    "Bool",
    "I32",
    "I64",
    "U32",
    "U64",
    "F32",
    "F64",
    "Date",
    "DateTime",
    "Blob",
}
INTEGER_TYPES = {"I32", "I64", "U32", "U64"}
FLOAT_TYPES = {"F32", "F64"}
DATE_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})$")
DATETIME_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.(\d+))?(?:Z|[+-]\d{2}:\d{2})$"
)


@dataclass(frozen=True)
class PropertySpec:
    name: str
    raw_type: str
    base_type: str
    nullable: bool
    is_list: bool = False
    vector_dim: int | None = None
    enum_values: tuple[str, ...] = ()
    is_key: bool = False
    is_unique: bool = False
    is_index: bool = False
    embed_source: str | None = None
    embed_model: str | None = None
    description: str | None = None
    rename_from: str | None = None


@dataclass(frozen=True)
class RangeConstraint:
    prop: str
    min_val: float | None
    max_val: float | None


@dataclass(frozen=True)
class CheckConstraint:
    prop: str
    pattern: str


@dataclass(frozen=True)
class InterfaceSpec:
    name: str
    properties: dict[str, PropertySpec] = field(default_factory=dict)


@dataclass(frozen=True)
class NodeSpec:
    name: str
    implements: tuple[str, ...] = ()
    instruction: str | None = None
    rename_from: str | None = None
    properties: dict[str, PropertySpec] = field(default_factory=dict)
    key_tuple: tuple[str, ...] = ()
    unique_tuples: tuple[tuple[str, ...], ...] = ()
    index_tuples: tuple[tuple[str, ...], ...] = ()
    ranges: tuple[RangeConstraint, ...] = ()
    checks: tuple[CheckConstraint, ...] = ()


@dataclass(frozen=True)
class EdgeSpec:
    name: str
    src_type: str
    dst_type: str
    card_min: int | None = None
    card_max: int | None = None
    instruction: str | None = None
    rename_from: str | None = None
    properties: dict[str, PropertySpec] = field(default_factory=dict)
    key_tuple: tuple[str, ...] = ()
    unique_tuples: tuple[tuple[str, ...], ...] = ()
    index_tuples: tuple[tuple[str, ...], ...] = ()


@dataclass(frozen=True)
class SchemaIR:
    interfaces: dict[str, InterfaceSpec]
    nodes: dict[str, NodeSpec]
    edges: dict[str, EdgeSpec]

    def edge_endpoints(self) -> dict[str, tuple[str, str]]:
        return {name: (spec.src_type, spec.dst_type) for name, spec in self.edges.items()}

    def required_outgoing_edges(self, node_type: str) -> set[str]:
        return {
            name
            for name, spec in self.edges.items()
            if spec.src_type == node_type and (spec.card_min or 0) >= 1
        }

    def node_key_fields(self, node_type: str) -> tuple[str, ...]:
        spec = self.nodes.get(node_type)
        if spec is None:
            raise OmniOpsError(f"Unknown node type in schema: {node_type!r}", EXIT_PREFLIGHT)
        if spec.key_tuple:
            return spec.key_tuple
        return tuple(p.name for p in spec.properties.values() if p.is_key)

    def edge_key_fields(self, edge_type: str) -> tuple[str, ...]:
        spec = self.edges.get(edge_type)
        if spec is None:
            raise OmniOpsError(f"Unknown edge type in schema: {edge_type!r}", EXIT_PREFLIGHT)
        return tuple(k for k in spec.key_tuple if k not in ("@src", "@dst"))

    def vector_columns(self) -> dict[str, list[tuple[str, int]]]:
        out: dict[str, list[tuple[str, int]]] = {}
        for name, spec in self.nodes.items():
            vecs = [
                (p.name, p.vector_dim)
                for p in spec.properties.values()
                if p.vector_dim is not None
            ]
            if vecs:
                out[name] = vecs
        return out

    def embed_spec(self, types: Sequence[str] | None = None) -> dict[str, Any]:
        selected = set(types) if types else set(self.nodes.keys())
        unknown = selected - set(self.nodes.keys())
        if unknown:
            raise OmniOpsError(
                f"embed_spec requested unknown node types: {sorted(unknown)}", EXIT_PREFLIGHT
            )
        dims: set[int] = set()
        type_cfg: dict[str, dict[str, Any]] = {}
        for name, spec in self.nodes.items():
            if name not in selected:
                continue
            for prop in spec.properties.values():
                if prop.embed_source and prop.vector_dim is not None:
                    dims.add(prop.vector_dim)
                    type_cfg[name] = {
                        "target": prop.name,
                        "fields": [prop.embed_source],
                    }
                    break
        if not type_cfg:
            raise OmniOpsError("Schema defines no @embed vector properties for selected types", EXIT_PREFLIGHT)
        if len(dims) != 1:
            raise OmniOpsError(
                f"Selected @embed types span mixed vector dimensions {sorted(dims)}; filter with --types",
                EXIT_PREFLIGHT,
            )
        return {"dimension": next(iter(dims)), "types": type_cfg}

    def compile_extraction_json_schema(
        self,
        node_type: str,
        *,
        exclude_fields: Sequence[str] = (),
        include_quote_field: bool = False,
        extra_properties: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Compile a strict JSON Schema for structured LLM output from a `.pg` node type."""
        spec = self.nodes.get(node_type)
        if spec is None:
            raise OmniOpsError(f"Unknown node type {node_type!r}", EXIT_PREFLIGHT)

        excluded = set(exclude_fields)
        props: dict[str, Any] = {}
        required: list[str] = []

        for pname, p in spec.properties.items():
            if pname in excluded or p.vector_dim is not None or p.base_type == "Blob":
                continue
            prop_schema = _property_to_json_schema(p)
            if p.description:
                prop_schema["description"] = p.description
            props[pname] = prop_schema
            required.append(pname)

        if include_quote_field and "quote" not in props:
            props["quote"] = {
                "type": ["string", "null"],
                "description": "Exact contiguous substring from source text, or null.",
            }
            required.append("quote")

        if extra_properties:
            for k, v in extra_properties.items():
                props[k] = v
                if k not in required:
                    required.append(k)

        return {
            "type": "object",
            "properties": {
                "items": {
                    "type": "array",
                    "description": spec.instruction or f"Extracted {node_type} records.",
                    "items": {
                        "type": "object",
                        "properties": props,
                        "required": required,
                    },
                }
            },
            "required": ["items"],
        }

    def validate_node_record(self, node_type: str, data: dict[str, Any]) -> list[str]:
        """Validate required fields, enums, ranges, checks, dates, and vectors against schema."""
        spec = self.nodes.get(node_type)
        if spec is None:
            return [f"Unknown node type {node_type!r}"]
        errors: list[str] = []

        for pname, p in spec.properties.items():
            val = data.get(pname)
            if val is None:
                if not p.nullable and p.vector_dim is None:
                    errors.append(f"{node_type}.{pname} is required (non-nullable)")
                continue

            if p.vector_dim is not None:
                if not isinstance(val, list) or len(val) != p.vector_dim:
                    errors.append(f"{node_type}.{pname} expects Vector({p.vector_dim})")
                continue

            if p.is_list:
                if not isinstance(val, list):
                    errors.append(f"{node_type}.{pname} expects list of {p.base_type}")
                    continue
                for idx, elem in enumerate(val):
                    err = _validate_scalar_value(p, elem)
                    if err:
                        errors.append(f"{node_type}.{pname}[{idx}] {err}")
            else:
                err = _validate_scalar_value(p, val)
                if err:
                    errors.append(f"{node_type}.{pname} {err}")

        for rng in spec.ranges:
            val = data.get(rng.prop)
            if val is None:
                continue
            items = val if isinstance(val, list) else [val]
            for item in items:
                if not isinstance(item, (int, float)) or isinstance(item, bool):
                    errors.append(f"{node_type}.{rng.prop} @range expects numeric value, got {item!r}")
                    continue
                if rng.min_val is not None and float(item) < rng.min_val:
                    errors.append(f"{node_type}.{rng.prop}={item} < @range min {rng.min_val}")
                if rng.max_val is not None and float(item) > rng.max_val:
                    errors.append(f"{node_type}.{rng.prop}={item} > @range max {rng.max_val}")

        for chk in spec.checks:
            val = data.get(chk.prop)
            if val is None:
                continue
            if not isinstance(val, str) or re.search(chk.pattern, val) is None:
                errors.append(f"{node_type}.{chk.prop} failed @check({chk.pattern!r})")

        return errors


def _validate_scalar_value(prop: PropertySpec, val: Any) -> str | None:
    if prop.enum_values:
        if not isinstance(val, str) or val not in prop.enum_values:
            return f"invalid enum {val!r}; expected one of {prop.enum_values}"
        return None
    bt = prop.base_type
    if bt == "String":
        return None if isinstance(val, str) else f"expects String, got {type(val).__name__}"
    if bt == "Bool":
        return None if isinstance(val, bool) else f"expects Bool, got {type(val).__name__}"
    if bt in INTEGER_TYPES:
        if isinstance(val, bool) or not isinstance(val, int):
            return f"expects {bt}, got {type(val).__name__}"
        if bt.startswith("U") and val < 0:
            return f"{bt} cannot be negative ({val})"
        return None
    if bt in FLOAT_TYPES:
        if isinstance(val, bool) or not isinstance(val, (int, float)):
            return f"expects {bt}, got {type(val).__name__}"
        return None
    if bt == "Date":
        if isinstance(val, int) and not isinstance(val, bool):
            return None
        if not isinstance(val, str) or not DATE_RE.match(val):
            return f"expects Date YYYY-MM-DD, got {val!r}"
        try:
            date.fromisoformat(val)
        except ValueError:
            return f"invalid calendar Date {val!r}"
        return None
    if bt == "DateTime":
        if not isinstance(val, str):
            return f"expects DateTime string, got {type(val).__name__}"
        m = DATETIME_RE.match(val)
        if not m:
            return f"expects ISO DateTime, got {val!r}"
        frac = m.group(1) or ""
        if len(frac) > 3 and not (len(frac) == 6 and frac.endswith("000")):
            return f"DateTime precision exceeds milliseconds (.123 or .123000 required): {val!r}"
        return None
    return None


def _property_to_json_schema(prop: PropertySpec) -> dict[str, Any]:
    if prop.enum_values:
        base: dict[str, Any] = {"type": "string", "enum": list(prop.enum_values)}
    elif prop.base_type == "String":
        base = {"type": "string"}
    elif prop.base_type == "Bool":
        base = {"type": "boolean"}
    elif prop.base_type in INTEGER_TYPES:
        base = {"type": "integer"}
    elif prop.base_type in FLOAT_TYPES:
        base = {"type": "number"}
    elif prop.base_type in ("Date", "DateTime"):
        base = {"type": "string"}
    else:
        base = {"type": "string"}

    if prop.is_list:
        schema: dict[str, Any] = {"type": "array", "items": base}
    else:
        schema = dict(base)

    if prop.nullable:
        if isinstance(schema.get("type"), str):
            schema["type"] = [schema["type"], "null"]
        elif "enum" in schema:
            schema = {"anyOf": [schema, {"type": "null"}]}
    return schema


def strip_pg_comments(text: str) -> str:
    """Strip `//` line comments and `/* */` block comments outside quoted strings."""
    out: list[str] = []
    i = 0
    n = len(text)
    in_quote: str | None = None
    escaped = False

    while i < n:
        ch = text[i]
        if in_quote is not None:
            out.append(ch)
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == in_quote:
                in_quote = None
            i += 1
            continue

        if ch in ('"', "'"):
            in_quote = ch
            out.append(ch)
            i += 1
            continue

        if ch == "/" and i + 1 < n:
            nxt = text[i + 1]
            if nxt == "/":
                while i < n and text[i] != "\n":
                    i += 1
                continue
            if nxt == "*":
                i += 2
                while i + 1 < n and not (text[i] == "*" and text[i + 1] == "/"):
                    if text[i] == "\n":
                        out.append("\n")
                    i += 1
                i += 2
                continue

        out.append(ch)
        i += 1
    return "".join(out)


def _skip_ws(text: str, pos: int) -> int:
    n = len(text)
    while pos < n and text[pos].isspace():
        pos += 1
    return pos


def _read_quoted_literal(text: str, pos: int) -> tuple[str, int]:
    quote = text[pos]
    pos += 1
    buf: list[str] = []
    escaped = False
    n = len(text)
    while pos < n:
        ch = text[pos]
        if escaped:
            if ch == "n":
                buf.append("\n")
            elif ch == "t":
                buf.append("\t")
            else:
                buf.append(ch)
            escaped = False
            pos += 1
            continue
        if ch == "\\":
            escaped = True
            pos += 1
            continue
        if ch == quote:
            return "".join(buf), pos + 1
        buf.append(ch)
        pos += 1
    raise OmniOpsError("Unterminated string literal in .pg schema", EXIT_PREFLIGHT)


def _read_balanced_parens(text: str, pos: int) -> tuple[str, int]:
    """Read `(...)` starting at `pos` (pointing to '(') and return (inner_text, next_pos)."""
    assert text[pos] == "("
    depth = 0
    in_quote: str | None = None
    escaped = False
    start = pos + 1
    n = len(text)
    while pos < n:
        ch = text[pos]
        if in_quote is not None:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == in_quote:
                in_quote = None
        else:
            if ch in ('"', "'"):
                in_quote = ch
            elif ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    return text[start:pos], pos + 1
        pos += 1
    raise OmniOpsError("Unbalanced '(' in .pg schema", EXIT_PREFLIGHT)


def _read_balanced_braces(text: str, pos: int) -> tuple[str, int]:
    assert text[pos] == "{"
    depth = 0
    in_quote: str | None = None
    escaped = False
    start = pos + 1
    n = len(text)
    while pos < n:
        ch = text[pos]
        if in_quote is not None:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == in_quote:
                in_quote = None
        else:
            if ch in ('"', "'"):
                in_quote = ch
            elif ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    return text[start:pos], pos + 1
        pos += 1
    raise OmniOpsError("Unbalanced '{' in .pg schema", EXIT_PREFLIGHT)


def _parse_single_quoted_arg(inner: str) -> str:
    s = inner.strip()
    if (s.startswith('"') and s.endswith('"')) or (s.startswith("'") and s.endswith("'")):
        try:
            val = json.loads(s)
            return str(val)
        except json.JSONDecodeError:
            return s[1:-1]
    return s


def _parse_card(inner: str) -> tuple[int | None, int | None]:
    s = inner.strip()
    if ".." not in s:
        val = int(s)
        return val, val
    left, right = s.split("..", 1)
    cmin = int(left.strip()) if left.strip() else None
    cmax = int(right.strip()) if right.strip() else None
    return cmin, cmax


def _parse_range_bounds(expr: str) -> tuple[float | None, float | None]:
    s = expr.strip()
    if ".." not in s:
        val = float(s)
        return val, val
    left, right = s.split("..", 1)
    rmin = float(left.strip()) if left.strip() else None
    rmax = float(right.strip()) if right.strip() else None
    return rmin, rmax


def _split_top_level_statements(body: str) -> list[str]:
    """Split a node/edge/interface body into individual logical statements/lines."""
    stmts: list[str] = []
    buf: list[str] = []
    paren_depth = 0
    bracket_depth = 0
    in_quote: str | None = None
    escaped = False

    for ch in body:
        if in_quote is not None:
            buf.append(ch)
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == in_quote:
                in_quote = None
            continue

        if ch in ('"', "'"):
            in_quote = ch
            buf.append(ch)
            continue
        if ch == "(":
            paren_depth += 1
        elif ch == ")":
            paren_depth = max(0, paren_depth - 1)
        elif ch == "[":
            bracket_depth += 1
        elif ch == "]":
            bracket_depth = max(0, bracket_depth - 1)

        if ch == "\n" and paren_depth == 0 and bracket_depth == 0:
            item = "".join(buf).strip()
            if item:
                stmts.append(item)
            buf.clear()
        else:
            buf.append(ch)

    tail = "".join(buf).strip()
    if tail:
        stmts.append(tail)
    return stmts


def _parse_body_block(
    body: str,
) -> tuple[
    dict[str, PropertySpec],
    tuple[str, ...],
    list[tuple[str, ...]],
    list[tuple[str, ...]],
    list[RangeConstraint],
    list[CheckConstraint],
    str | None,
]:
    props: dict[str, PropertySpec] = {}
    key_tuple: tuple[str, ...] = ()
    unique_tuples: list[tuple[str, ...]] = []
    index_tuples: list[tuple[str, ...]] = []
    ranges: list[RangeConstraint] = []
    checks: list[CheckConstraint] = []
    body_instruction: str | None = None

    for stmt in _split_top_level_statements(body):
        if stmt.startswith("@"):
            m_dir = re.match(r"^@([A-Za-z_][A-Za-z0-9_]*)\s*\(", stmt)
            if not m_dir:
                continue
            dname = m_dir.group(1)
            inner, _ = _read_balanced_parens(stmt, stmt.index("("))
            if dname == "key":
                key_tuple = tuple(x.strip() for x in inner.split(",") if x.strip())
            elif dname == "unique":
                unique_tuples.append(tuple(x.strip() for x in inner.split(",") if x.strip()))
            elif dname == "index":
                index_tuples.append(tuple(x.strip() for x in inner.split(",") if x.strip()))
            elif dname == "range":
                parts = [x.strip() for x in inner.split(",", 1)]
                if len(parts) == 2:
                    rmin, rmax = _parse_range_bounds(parts[1])
                    ranges.append(RangeConstraint(prop=parts[0], min_val=rmin, max_val=rmax))
            elif dname == "check":
                parts = [x.strip() for x in inner.split(",", 1)]
                if len(parts) == 2:
                    checks.append(CheckConstraint(prop=parts[0], pattern=_parse_single_quoted_arg(parts[1])))
            elif dname == "instruction":
                body_instruction = _parse_single_quoted_arg(inner)
            continue

        m_prop = re.match(r"^([A-Za-z_][A-Za-z0-9_]*)\s*:\s*(.+)$", stmt, re.DOTALL)
        if not m_prop:
            raise OmniOpsError(f"Unrecognized property declaration in .pg body: {stmt!r}", EXIT_PREFLIGHT)

        pname = m_prop.group(1)
        rest = m_prop.group(2).strip()

        raw_type, dec_str = _split_type_and_decorators(rest)
        nullable = raw_type.endswith("?")
        core_type = raw_type[:-1].strip() if nullable else raw_type.strip()

        is_list = False
        vector_dim: int | None = None
        enum_values: tuple[str, ...] = ()
        base_type = core_type

        if core_type.startswith("[") and core_type.endswith("]"):
            is_list = True
            base_type = core_type[1:-1].strip()
        elif core_type.startswith("Vector(") and core_type.endswith(")"):
            vector_dim = int(core_type[7:-1].strip())
            base_type = "Vector"
        elif core_type.startswith("enum(") and core_type.endswith(")"):
            inner_enum = core_type[5:-1]
            enum_values = tuple(v.strip() for v in inner_enum.split(",") if v.strip())
            base_type = "enum"

        is_key = False
        is_unique = False
        is_index = False
        embed_source: str | None = None
        embed_model: str | None = None
        description: str | None = None
        rename_from: str | None = None

        dpos = 0
        while dpos < len(dec_str):
            dpos = _skip_ws(dec_str, dpos)
            if dpos >= len(dec_str):
                break
            if dec_str[dpos] != "@":
                dpos += 1
                continue
            m_name = re.match(r"@([A-Za-z_][A-Za-z0-9_]*)", dec_str[dpos:])
            if not m_name:
                break
            dname = m_name.group(1)
            dpos += len(m_name.group(0))
            dpos = _skip_ws(dec_str, dpos)
            arg_inner = ""
            if dpos < len(dec_str) and dec_str[dpos] == "(":
                arg_inner, dpos = _read_balanced_parens(dec_str, dpos)

            if dname == "key":
                is_key = True
            elif dname == "unique":
                is_unique = True
            elif dname == "index":
                is_index = True
            elif dname == "description":
                description = _parse_single_quoted_arg(arg_inner)
            elif dname == "rename_from":
                rename_from = _parse_single_quoted_arg(arg_inner)
            elif dname == "embed":
                m_src = re.match(r'\s*(?:"([^"]+)"|([A-Za-z_][A-Za-z0-9_]*))', arg_inner)
                if m_src:
                    embed_source = m_src.group(1) or m_src.group(2)
                m_mod = re.search(r'model\s*=\s*"([^"]+)"', arg_inner)
                if m_mod:
                    embed_model = m_mod.group(1)

        props[pname] = PropertySpec(
            name=pname,
            raw_type=raw_type,
            base_type=base_type,
            nullable=nullable,
            is_list=is_list,
            vector_dim=vector_dim,
            enum_values=enum_values,
            is_key=is_key,
            is_unique=is_unique,
            is_index=is_index,
            embed_source=embed_source,
            embed_model=embed_model,
            description=description,
            rename_from=rename_from,
        )

    return props, key_tuple, unique_tuples, index_tuples, ranges, checks, body_instruction


def _split_type_and_decorators(rest: str) -> tuple[str, str]:
    s = rest.strip()
    if s.startswith("enum(") or s.startswith("Vector("):
        idx = s.index("(")
        _, after_paren = _read_balanced_parens(s, idx)
        if after_paren < len(s) and s[after_paren] == "?":
            after_paren += 1
        return s[:after_paren].strip(), s[after_paren:].strip()
    if s.startswith("["):
        end_b = s.index("]") + 1
        if end_b < len(s) and s[end_b] == "?":
            end_b += 1
        return s[:end_b].strip(), s[end_b:].strip()
    m = re.match(r"^([A-Za-z_][A-Za-z0-9_]*\??)(.*)$", s, re.DOTALL)
    if not m:
        raise OmniOpsError(f"Invalid property type in .pg schema: {rest!r}", EXIT_PREFLIGHT)
    return m.group(1).strip(), m.group(2).strip()


def parse_pg_schema(source: str | Path) -> SchemaIR:
    """Parse an Omnigraph `.pg` schema file or string into a structured `SchemaIR`."""
    raw = source.read_text(encoding="utf-8") if isinstance(source, Path) else source
    text = strip_pg_comments(raw)

    interfaces: dict[str, InterfaceSpec] = {}
    nodes: dict[str, NodeSpec] = {}
    edges: dict[str, EdgeSpec] = {}

    pos = 0
    n = len(text)
    while pos < n:
        pos = _skip_ws(text, pos)
        if pos >= n:
            break

        m_kw = re.match(r"(interface|node|edge)\b", text[pos:])
        if not m_kw:
            snippet = text[pos : pos + 80].strip()
            raise OmniOpsError(f"Unexpected top-level .pg token near: {snippet!r}", EXIT_PREFLIGHT)

        kind = m_kw.group(1)
        pos += len(kind)
        pos = _skip_ws(text, pos)

        if kind == "interface":
            m_name = re.match(r"([A-Za-z_][A-Za-z0-9_]*)", text[pos:])
            if not m_name:
                raise OmniOpsError("Expected interface name in .pg schema", EXIT_PREFLIGHT)
            iname = m_name.group(1)
            pos = _skip_ws(text, pos + len(iname))
            if pos >= n or text[pos] != "{":
                raise OmniOpsError(f"Expected '{{' after interface {iname}", EXIT_PREFLIGHT)
            body, pos = _read_balanced_braces(text, pos)
            props, *_ = _parse_body_block(body)
            interfaces[iname] = InterfaceSpec(name=iname, properties=props)

        elif kind == "node":
            m_name = re.match(r"([A-Za-z_][A-Za-z0-9_]*)", text[pos:])
            if not m_name:
                raise OmniOpsError("Expected node name in .pg schema", EXIT_PREFLIGHT)
            nname = m_name.group(1)
            pos = _skip_ws(text, pos + len(nname))

            implements: tuple[str, ...] = ()
            if text[pos:].startswith("implements"):
                pos = _skip_ws(text, pos + len("implements"))
                impl_list: list[str] = []
                while pos < n:
                    m_i = re.match(r"([A-Za-z_][A-Za-z0-9_]*)", text[pos:])
                    if not m_i:
                        break
                    impl_list.append(m_i.group(1))
                    pos = _skip_ws(text, pos + len(m_i.group(0)))
                    if pos < n and text[pos] == ",":
                        pos = _skip_ws(text, pos + 1)
                        continue
                    break
                implements = tuple(impl_list)

            instruction: str | None = None
            rename_from: str | None = None
            while pos < n and text[pos] == "@":
                m_d = re.match(r"@([A-Za-z_][A-Za-z0-9_]*)\s*\(", text[pos:])
                if not m_d:
                    break
                dname = m_d.group(1)
                inner, pos = _read_balanced_parens(text, pos + len(m_d.group(0)) - 1)
                if dname == "instruction":
                    instruction = _parse_single_quoted_arg(inner)
                elif dname == "rename_from":
                    rename_from = _parse_single_quoted_arg(inner)
                pos = _skip_ws(text, pos)

            if pos >= n or text[pos] != "{":
                raise OmniOpsError(f"Expected '{{' in node {nname}", EXIT_PREFLIGHT)
            body, pos = _read_balanced_braces(text, pos)
            props, key_t, uniq_t, idx_t, ranges, checks, body_inst = _parse_body_block(body)
            merged_props: dict[str, PropertySpec] = {}
            for iface_name in implements:
                iface = interfaces.get(iface_name)
                if iface is not None:
                    merged_props.update(iface.properties)
            merged_props.update(props)

            nodes[nname] = NodeSpec(
                name=nname,
                implements=implements,
                instruction=instruction or body_inst,
                rename_from=rename_from,
                properties=merged_props,
                key_tuple=key_t,
                unique_tuples=tuple(uniq_t),
                index_tuples=tuple(idx_t),
                ranges=tuple(ranges),
                checks=tuple(checks),
            )

        elif kind == "edge":
            m_hdr = re.match(
                r"([A-Za-z_][A-Za-z0-9_]*)\s*:\s*([A-Za-z_][A-Za-z0-9_]*)\s*->\s*([A-Za-z_][A-Za-z0-9_]*)",
                text[pos:],
            )
            if not m_hdr:
                raise OmniOpsError(f"Invalid edge header near: {text[pos:pos+60]!r}", EXIT_PREFLIGHT)
            ename, src_t, dst_t = m_hdr.group(1), m_hdr.group(2), m_hdr.group(3)
            pos = _skip_ws(text, pos + len(m_hdr.group(0)))

            card_min: int | None = None
            card_max: int | None = None
            instruction = None
            rename_from = None
            while pos < n and text[pos] == "@":
                m_d = re.match(r"@([A-Za-z_][A-Za-z0-9_]*)\s*\(", text[pos:])
                if not m_d:
                    break
                dname = m_d.group(1)
                inner, pos = _read_balanced_parens(text, pos + len(m_d.group(0)) - 1)
                if dname == "card":
                    card_min, card_max = _parse_card(inner)
                elif dname == "instruction":
                    instruction = _parse_single_quoted_arg(inner)
                elif dname == "rename_from":
                    rename_from = _parse_single_quoted_arg(inner)
                pos = _skip_ws(text, pos)

            props = {}
            key_t = ()
            uniq_t = []
            idx_t = []
            body_inst = None
            if pos < n and text[pos] == "{":
                body, pos = _read_balanced_braces(text, pos)
                props, key_t, uniq_t, idx_t, _, _, body_inst = _parse_body_block(body)

            edges[ename] = EdgeSpec(
                name=ename,
                src_type=src_t,
                dst_type=dst_t,
                card_min=card_min,
                card_max=card_max,
                instruction=instruction or body_inst,
                rename_from=rename_from,
                properties=props,
                key_tuple=key_t,
                unique_tuples=tuple(uniq_t),
                index_tuples=tuple(idx_t),
            )

    return SchemaIR(interfaces=interfaces, nodes=nodes, edges=edges)
