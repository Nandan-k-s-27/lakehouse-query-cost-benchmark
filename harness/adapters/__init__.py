"""Adapters are imported on demand, so that each platform's driver stays optional."""

from __future__ import annotations

from importlib import import_module

from harness.adapters.base import Adapter

_CLASSES = {
    "duckdb": "DuckDBAdapter",
    "snowflake": "SnowflakeAdapter",
    "databricks": "DatabricksAdapter",
    "fabric": "FabricAdapter",
}


def create(platform: str, config: dict) -> Adapter:
    return getattr(import_module(f"harness.adapters.{platform}"), _CLASSES[platform])(config)
