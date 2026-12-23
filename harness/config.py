"""Reads config/bench.toml. The local DuckDB target works without it."""

from __future__ import annotations

import math
import os
import tomllib

from harness.sqlfiles import ROOT, validate_identifier

# Copied into the public context file. Everything else in the config stays private.
PUBLIC_KEYS = ("edition", "units_per_hour", "unit_price_usd", "price_source")
PRICE_KEYS = ("units_per_hour", "unit_price_usd", "price_source")

ALLOWED_KEYS: dict[str, frozenset[str]] = {
    "duckdb": frozenset({"memory_limit", "threads"}),
    "snowflake": frozenset(
        {
            "connection_name",
            "database",
            "warehouse",
            "credit_quota",
            "edition",
            "units_per_hour",
            "unit_price_usd",
            "price_source",
        }
    ),
    "databricks": frozenset(
        {
            "profile",
            "warehouse_id",
            "catalog",
            "region",
            "edition",
            "units_per_hour",
            "unit_price_usd",
            "price_source",
        }
    ),
    "fabric": frozenset(
        {
            "server",
            "warehouse",
            "lakehouse",
            "workspace_id",
            "lakehouse_id",
            "region",
            "capacity",
            "query_acceleration",
            "edition",
            "units_per_hour",
            "unit_price_usd",
            "price_source",
        }
    ),
}

REQUIRED_KEYS: dict[str, tuple[str, ...]] = {
    "duckdb": (),
    "snowflake": ("connection_name", "database", "warehouse"),
    "databricks": ("warehouse_id", "catalog"),
    "fabric": ("server", "warehouse", "lakehouse", "workspace_id", "lakehouse_id", "capacity"),
}

_IDENTIFIER_KEYS: dict[str, tuple[str, ...]] = {
    "snowflake": ("database", "warehouse"),
    "databricks": ("catalog",),
    "fabric": ("warehouse", "lakehouse"),
}


def _is_positive_finite_number(value: object) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value > 0


def load_config(platform: str) -> dict:
    if platform not in ALLOWED_KEYS:
        raise SystemExit(f"unknown platform {platform!r}")
    path = ROOT / os.environ.get("BENCH_CONFIG", "config/bench.toml")
    if not path.exists():
        if platform == "duckdb":
            return {}
        raise SystemExit(f"{path} is missing. Copy config/bench.example.toml to it and fill in [{platform}].")
    try:
        parsed = tomllib.loads(path.read_text("utf-8"))
    except tomllib.TOMLDecodeError as error:
        raise SystemExit(f"{path} is not valid TOML: {error}") from None

    if platform not in parsed:
        if platform == "duckdb":
            return {}
        raise SystemExit(f"[{platform}] section is missing from {path.name}.")

    config = parsed[platform]
    if not isinstance(config, dict):
        raise SystemExit(f"[{platform}] in {path.name} must be a TOML table.")

    unknown = sorted(set(config) - ALLOWED_KEYS[platform])
    if unknown:
        raise SystemExit(f"unknown key(s) in [{platform}] of {path.name}: {', '.join(unknown)}")

    if platform != "duckdb":
        missing = [key for key in PRICE_KEYS if key not in config]
        if missing:
            raise SystemExit(f"[{platform}] in {path.name} needs {', '.join(missing)}, or no cost can be reported.")
        for key in ("units_per_hour", "unit_price_usd"):
            if not _is_positive_finite_number(config[key]):
                raise SystemExit(f"[{platform}].{key} in {path.name} must be a finite number greater than 0.")
        if not isinstance(config["price_source"], str) or not config["price_source"].strip():
            raise SystemExit(f"[{platform}].price_source in {path.name} must be a non-empty string.")
        if "credit_quota" in config and not _is_positive_finite_number(config["credit_quota"]):
            raise SystemExit(f"[{platform}].credit_quota in {path.name} must be a finite number greater than 0.")
        if "query_acceleration" in config and not isinstance(config["query_acceleration"], bool):
            raise SystemExit(f"[{platform}].query_acceleration in {path.name} must be true or false.")
    elif "threads" in config and (
        not isinstance(config["threads"], int) or isinstance(config["threads"], bool) or config["threads"] <= 0
    ):
        raise SystemExit(f"[duckdb].threads in {path.name} must be a positive integer.")

    absent = [key for key in REQUIRED_KEYS[platform] if key not in config]
    if absent:
        raise SystemExit(f"[{platform}] in {path.name} needs {', '.join(absent)}.")

    allow_dash = platform == "fabric"
    for key in _IDENTIFIER_KEYS.get(platform, ()):
        if key in config:
            try:
                validate_identifier(config[key], f"[{platform}].{key}", allow_dash=allow_dash)
            except ValueError as error:
                raise SystemExit(f"{error} in {path.name}") from None

    return config


def public_context(config: dict) -> dict:
    return {key: config[key] for key in PUBLIC_KEYS if key in config}
