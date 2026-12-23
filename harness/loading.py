"""Builds the tables of one physical design, and checks them against the generator's control totals."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from generator.generate import CONTROL_KEY
from harness.adapters.base import Adapter
from harness.config import public_context
from harness.records import CsvLog, Run, runs_path, utc_now, write_json
from harness.sqlfiles import ROOT, Platform, Variant, render, template_statements


def manifest_differences(ours: dict, published: dict) -> list[str]:
    """File sizes may differ between Parquet writers. Everything else describes the rows and must be equal."""
    if ours["chunks"] != published["chunks"]:
        return [f"{ours['chunks']} chunks instead of {published['chunks']}, which gives different rows"]
    problems = []
    our_tables, pub_tables = ours["tables"], published["tables"]
    for name in sorted(set(pub_tables) - set(our_tables)):
        problems.append(f"{name}: missing from local manifest")
    for name in sorted(set(our_tables) - set(pub_tables)):
        problems.append(f"{name}: unexpected table not in published manifest")
    for name in sorted(set(pub_tables) & set(our_tables)):
        table, expected_table = our_tables[name], pub_tables[name]
        for key, value in expected_table.items():
            if key != "bytes" and table.get(key) != value:
                problems.append(f"{name}.{key}: {table.get(key)} instead of {value}")
    return problems


def verify(adapter: Adapter, schema: str, manifest: dict) -> list[str]:
    """Compare every loaded table with the generator's control totals."""
    problems = []
    for table, control in manifest["tables"].items():
        names = ["rows", "key_sum"]
        columns = ["COUNT(*)", f"SUM({CONTROL_KEY[table]})"]
        if "min_ts" in control:  # timestamps and quantities catch a time zone shift or a damaged column
            names += ["quantity_sum", "min_ts", "max_ts"]
            columns += ["SUM(CAST(quantity AS BIGINT))", "MIN(order_ts)", "MAX(order_ts)"]
        row = adapter.execute(f"SELECT {', '.join(columns)} FROM {schema}.{table}").rows[0]
        for name, value in zip(names, row, strict=True):
            if value is None:  # an empty table has no sum, minimum or maximum
                actual = None
            elif isinstance(value, datetime):
                actual = value.replace(tzinfo=None).isoformat(sep=" ", timespec="microseconds")
            else:
                actual = int(value)
            if actual != control[name]:
                problems.append(f"{schema}.{table}: {name} is {actual}, expected {control[name]}")
    return problems


def build(adapter: Adapter, platform: Platform, variant: Variant, orders: int, config: dict, out: Path) -> None:
    """Create one physical design and record what building it took."""
    started = datetime.now(UTC)
    session = f"build-{platform.name}-{variant.name}-{started:%Y%m%dT%H%M%SZ}"
    values = {
        **adapter.script_values(),
        "schema": variant.schema,
        "baseline": platform.variants[platform.baseline].schema,
    }
    script = ROOT / "platforms" / platform.name / variant.script
    # The log is published, so it holds the statement with placeholder names instead of paths and database names.
    steps = list(zip(render(script, platform=platform.name, **values), template_statements(script), strict=True))
    context = {
        "session": session,
        "kind": "build",
        "platform": platform.name,
        "status": "running",
        "started_at": started.isoformat(timespec="seconds"),
        "orders": orders,
        "variants": {variant.name: variant.compare_to},
        **adapter.context(),
        **public_context(config),
    }

    context_path = out / f"{session}.context.json"
    out.mkdir(parents=True, exist_ok=True)
    with CsvLog(runs_path(context_path), Run) as log:
        write_json(context_path, context)
        status = "failed"
        try:
            for number, (sql, template) in enumerate(steps, start=1):
                run_id, began = f"{session}-{number:04d}", utc_now()
                summary = " ".join(template.split())[:80]
                statement_id, client_ms, answer = "", None, "error"
                try:
                    result = adapter.execute(sql, run_id)
                    statement_id, client_ms, answer = result.statement_id, round(result.client_ms, 3), "ok"
                except BaseException as error:
                    summary = f"{type(error).__name__}: {summary}"  # the message itself may name private objects
                    raise
                finally:
                    log.write(
                        Run(
                            run_id=run_id,
                            variant=variant.name,
                            query_id=f"S{number:02d}",
                            phase="build",
                            round=0,
                            started_at=began,
                            statement_id=statement_id,
                            client_ms=client_ms,
                            row_count=None,
                            answer=answer,
                            detail=summary,
                        )
                    )
                print(f"  {client_ms / 1000:8.2f} s  {summary}", flush=True)
            status = "ok"
        finally:
            write_json(context_path, context | {"status": status})
