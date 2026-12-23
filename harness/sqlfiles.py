"""Finds, fills in and splits the SQL files."""

from __future__ import annotations

import hashlib
import json
import re
import tomllib
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from string import Template

ROOT = Path(__file__).resolve().parent.parent
QUERY_IDS = ("A1", "A2", "A3", "W1", "W2", "J1", "J2", "M1")
QUERY_FILES = frozenset((*QUERY_IDS, "M1.verify"))
PLATFORMS = ("snowflake", "databricks", "fabric", "duckdb")
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_IDENT_DASH_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]*$")
_SCALE_RE = re.compile(r"^\d+[km]$")
_IDENTIFIER_KEYS = frozenset({"database", "warehouse", "catalog", "lakehouse"})
_QUALIFIED_KEYS = frozenset({"schema", "baseline"})


def validate_identifier(value: str, label: str, *, allow_dash: bool = False) -> str:
    """Ensure a SQL identifier contains only safe characters (no quotes, spaces, or delimiters)."""
    if not isinstance(value, str) or not value:
        raise ValueError(f"{label} must be a non-empty identifier")
    pattern = _IDENT_DASH_RE if allow_dash else _IDENT_RE
    if not pattern.fullmatch(value):
        raise ValueError(f"{label} {value!r} contains invalid identifier characters")
    return value


def escape_sql_literal(value: str) -> str:
    """Escape a value for inclusion inside a single-quoted SQL string literal."""
    return value.replace("'", "''")


def _validate_qualified_identifier(value: str, label: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{label} must be a non-empty identifier")
    for part in value.split("."):
        if part.startswith("[") and part.endswith("]"):
            validate_identifier(part[1:-1], label, allow_dash=True)
        else:
            validate_identifier(part, label, allow_dash=True)
    return value


def _validate_template_values(values: dict[str, str], *, platform: str = "") -> None:
    allow_dash = platform == "fabric"
    for key, value in values.items():
        if key == "database" and platform == "duckdb":
            continue  # DuckDB database is a local filesystem path, not a SQL identifier.
        if key in _IDENTIFIER_KEYS:
            validate_identifier(value, key, allow_dash=allow_dash)
        elif key in _QUALIFIED_KEYS:
            _validate_qualified_identifier(value, key)
        elif key == "scale" and not _SCALE_RE.fullmatch(value):
            raise ValueError(f"scale {value!r} must match <number>k or <number>m")


@dataclass(frozen=True)
class Variant:
    """One physical design of the same tables, kept in its own schema so that the queries never change."""

    name: str
    schema: str
    script: str | None = None
    compare_to: str | None = None
    skip: tuple[str, ...] = ()
    manual: bool = False


@dataclass(frozen=True)
class Platform:
    name: str
    label: str
    baseline: str
    tuned: str
    variants: dict[str, Variant]


def scale_name(orders: int) -> str:
    return f"{orders // 1_000_000}m" if orders % 1_000_000 == 0 else f"{orders // 1_000}k"


def load_platform(name: str, orders: int, config: dict) -> Platform:
    """Read platform.toml. Schema names carry the scale, so a small test load never replaces the full one."""
    if name not in PLATFORMS:
        raise ValueError(f"unknown platform {name!r}")
    raw = tomllib.loads((ROOT / "platforms" / name / "platform.toml").read_text("utf-8"))
    values = {key: str(value) for key, value in config.items()} | {"scale": scale_name(orders)}
    _validate_template_values(values, platform=name)
    variants = {
        key: Variant(
            key,
            Template(v["schema"]).substitute(values),
            v.get("script"),
            v.get("compare_to"),
            tuple(v.get("skip", ())),
            v.get("manual", False),
        )
        for key, v in raw["variants"].items()
    }
    return Platform(name, raw["label"], raw["baseline"], raw["tuned"], variants)


def split_statements(text: str) -> list[str]:
    """Split on semicolons outside comments and quoted strings. Drops -- and /* */ comments, keeps /*+ hints."""
    statements, current, i, quote = [], [], 0, None
    while i < len(text):
        char = text[i]
        if quote:
            current.append(char)
            if quote == "'" and char == "\\" and i + 1 < len(text) and text[i + 1] in ("'", "\\"):
                current.append(text[i + 1])
                i += 2
                continue
            if char == quote:
                quote = None
        elif text.startswith("--", i):
            end = text.find("\n", i)
            i = len(text) if end < 0 else end
            continue
        elif text.startswith("/*", i):
            end = text.find("*/", i + 2)
            if end < 0:
                raise ValueError("unclosed block comment in SQL text")
            if text.startswith("/*+", i):
                current.append(text[i : end + 2])
            else:
                current.append(" ")
            i = end + 2
            continue
        elif char in "'\"`":
            quote = char
            current.append(char)
        elif char == ";":
            statements.append("".join(current).strip())
            current = []
        else:
            current.append(char)
        i += 1
    if quote:
        raise ValueError(f"unclosed {quote} in SQL text")
    statements.append("".join(current).strip())
    return [s for s in statements if s]


def render(path: Path, *, platform: str | None = None, **values: str) -> list[str]:
    """Fill in ${name} placeholders and split. A missing value is an error, never an empty string."""
    if platform is None:
        if path.parent.name in PLATFORMS:
            platform = path.parent.name
        elif path.parent.parent.name in PLATFORMS:
            platform = path.parent.parent.name
    _validate_template_values(values, platform=platform or "")
    return split_statements(Template(path.read_text("utf-8")).substitute(values))


class _PlaceholderNames(dict):
    def __missing__(self, key: str) -> str:
        return f"${{{key}}}"


def template_statements(path: Path) -> list[str]:
    """The statements of render() with the placeholder names left in, so they hold no path, database name or id."""
    return split_statements(Template(path.read_text("utf-8")).substitute(_PlaceholderNames()))


def _query_path(platform: str, query_id: str, variant: str = "") -> Path:
    """A variant may bring its own text for a query, such as a join hint, in queries/<platform>/<variant>/."""
    if platform not in PLATFORMS:
        raise ValueError(f"unknown platform {platform!r}")
    if query_id not in QUERY_FILES:
        raise ValueError(f"unknown query {query_id!r}")
    folder = (ROOT / "queries" / platform).resolve()
    if variant:
        validate_identifier(variant, "variant", allow_dash=True)
        override = (folder / variant / f"{query_id}.sql").resolve()
        if not override.is_relative_to(folder):
            raise ValueError(f"variant path escapes {folder}")
        path = override if override.exists() else (folder / f"{query_id}.sql").resolve()
    else:
        path = (folder / f"{query_id}.sql").resolve()
    if not path.is_relative_to(folder):
        raise ValueError(f"query path escapes {folder}")
    return path


def query_sql(platform: str, query_id: str, schema: str, variant: str = "") -> str:
    path = _query_path(platform, query_id, variant)
    statements = render(path, platform=platform, schema=schema)
    if len(statements) != 1:
        raise ValueError(f"{path} must hold exactly one statement")
    return statements[0]


def queries_hash(platform: str, variants: Iterable[Variant], queries: Iterable[str]) -> str:
    """Identifies the text of every statement a session runs. Comments and schema names do not count."""
    queries = list(queries)
    texts = []
    for variant in variants:
        for query in queries:
            if query in variant.skip:
                continue
            paths = [_query_path(platform, query, variant.name)]
            if query == "M1":
                paths += [ROOT / "queries" / platform / "M1.setup.sql", _query_path(platform, "M1.verify")]
            texts.append([variant.name, query, *(template_statements(path) for path in paths)])
    return hashlib.sha256(json.dumps(texts).encode()).hexdigest()
