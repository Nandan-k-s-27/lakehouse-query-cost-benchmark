"""The `bench` command."""

from __future__ import annotations

import argparse
import difflib
import json
import os
import sys
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa

from generator.generate import CONTROL_KEY, generate
from harness import adapters
from harness.adapters.base import Adapter
from harness.answers import ExpectedAnswers
from harness.config import load_config, public_context
from harness.report import build_summary, load_sessions
from harness.runner import MEASURED_RUNS, CsvLog, Run, collect, read_csv, run_session, utc_now
from harness.sqlfiles import PLATFORMS, QUERY_IDS, ROOT, Platform, Variant, load_platform, query_sql, render, scale_name

RESULTS = ROOT / "results"


def _atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".partial")
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def parse_orders(text: str) -> int:
    units = {"k": 1_000, "m": 1_000_000}
    text = text.lower().replace("_", "").replace(",", "")
    try:
        value = int(text[:-1]) * units[text[-1]] if text[-1:] in units else int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"{text!r} is not a row count such as 1m or 100m") from None
    if value <= 0:
        raise argparse.ArgumentTypeError(f"{text!r} must be a positive row count such as 1m or 100m")
    return value


def data_folder(orders: int) -> Path:
    return ROOT / "data" / scale_name(orders)


def refuse_cloud_in_ci(platform: str) -> None:
    if platform != "duckdb" and os.environ.get("CI"):
        raise SystemExit(f"refusing to connect to {platform} while CI is set")


def require_yes(platform: Platform, yes: bool, action: str) -> None:
    if platform.name != "duckdb" and not yes:
        raise SystemExit(f"this {action} on {platform.label}; add --yes to go ahead")


def open_platform(name: str, orders: int) -> tuple[Platform, dict, Adapter]:
    refuse_cloud_in_ci(name)
    config = load_config(name)
    if name == "duckdb":
        config = {"database": str(data_folder(orders) / "bench.duckdb"), **config}
    return load_platform(name, orders, config), config, adapters.create(name, config)


def teardown_values(platform_name: str, config: dict, orders: int) -> dict[str, str]:
    required = {
        "snowflake": ("database", "warehouse"),
        "databricks": ("catalog",),
        "fabric": (),
    }.get(platform_name, ())
    missing = [key for key in required if key not in config]
    if missing:
        raise SystemExit(f"[{platform_name}] needs {', '.join(missing)} for teardown")
    values = {"scale": scale_name(orders)}
    for key in required:
        values[key] = str(config[key])
    return values


def read_manifest(orders: int) -> dict:
    path = data_folder(orders) / "parquet" / "manifest.json"
    if not path.exists():
        raise SystemExit(f"{path} is missing. Run `bench generate --orders {scale_name(orders)}` first.")
    return json.loads(path.read_text("utf-8"))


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
            actual = (
                value.replace(tzinfo=None).isoformat(sep=" ", timespec="microseconds")
                if isinstance(value, datetime)
                else int(value)
            )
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
    out.mkdir(parents=True, exist_ok=True)
    log = CsvLog(out / f"{session}.runs.csv", Run)
    status = "failed"
    try:
        for number, sql in enumerate(
            render(ROOT / "platforms" / platform.name / variant.script, platform=platform.name, **values), start=1
        ):
            run_id, began = f"{session}-{number:04d}", utc_now()
            result = adapter.execute(sql, run_id)
            summary = " ".join(sql.split())[:80]
            log.write(
                Run(
                    run_id,
                    variant.name,
                    f"S{number:02d}",
                    "build",
                    0,
                    began,
                    result.statement_id,
                    round(result.client_ms, 3),
                    None,
                    "ok",
                    summary,
                )
            )
            print(f"  {result.client_ms / 1000:8.2f} s  {summary}", flush=True)
        status = "ok"
    finally:
        log.close()
        _atomic_write_text(
            out / f"{session}.context.json",
            json.dumps(
                {
                    "session": session,
                    "kind": "build",
                    "platform": platform.name,
                    "status": status,
                    "started_at": started.isoformat(timespec="seconds"),
                    "orders": orders,
                    "variants": {variant.name: variant.compare_to},
                    **adapter.context(),
                    **public_context(config),
                },
                indent=2,
            )
            + "\n",
        )


def pick_variants(platform: Platform, names: str | None) -> list[Variant]:
    if not names:
        return [v for v in platform.variants.values() if not v.manual]
    unknown = set(names.split(",")) - set(platform.variants)
    if unknown:
        raise SystemExit(f"unknown design {', '.join(sorted(unknown))}; choose from {', '.join(platform.variants)}")
    return [platform.variants[name] for name in names.split(",")]


# --- commands -------------------------------------------------------------------------------------------


def cmd_generate(args: argparse.Namespace) -> None:
    if args.workers < 1:
        raise SystemExit("--workers must be at least 1")
    chunks = args.chunks or max(10, args.orders // 1_000_000)
    out = data_folder(args.orders) / "parquet"
    manifest = generate(out, args.orders, chunks, args.workers)
    for name, table in manifest["tables"].items():
        print(f"{name:<17} {table['rows']:>13,} rows  {table['files']:>4} files  {table['bytes'] / 1e6:>9,.1f} MB")
    print(f"written to {out}")
    published = RESULTS / "expected" / scale_name(args.orders) / "manifest.json"
    if published.exists():
        problems = manifest_differences(manifest, json.loads(published.read_text("utf-8")))
        if problems:
            raise SystemExit("this is not the published data set:\n" + "\n".join(problems))
        print("every row matches the published data set")


def cmd_load(args: argparse.Namespace) -> None:
    platform, config, adapter = open_platform(args.platform, args.orders)
    require_yes(platform, args.yes, "uploads files and runs billable DDL")
    manifest = read_manifest(args.orders)
    variants = pick_variants(platform, args.variants)
    with adapter:
        setup = ROOT / "platforms" / args.platform / "setup.sql"
        if setup.exists() and not args.skip_setup:
            for sql in render(setup, platform=args.platform, **adapter.script_values()):
                adapter.execute(sql)
        print("uploading files", flush=True)
        adapter.upload(data_folder(args.orders) / "parquet", scale_name(args.orders))
        problems = []
        for variant in variants:
            if variant.script:
                print(f"building {variant.name}", flush=True)
                build(adapter, platform, variant, args.orders, config, args.out)
            problems += verify(adapter, variant.schema, manifest)
    if problems:
        raise SystemExit("the loaded data does not match the generated files:\n" + "\n".join(problems))
    print(f"row counts and control totals match in: {', '.join(v.name for v in variants)}")


def cmd_expected(args: argparse.Namespace) -> None:
    platform, _, adapter = open_platform("duckdb", args.orders)
    schema = platform.variants[platform.baseline].schema
    answers = ExpectedAnswers(RESULTS / "expected" / scale_name(args.orders))
    manifest = read_manifest(args.orders)
    with adapter:
        problems = verify(adapter, schema, manifest)
        if problems:
            raise SystemExit("\n".join(problems))
        for query in QUERY_IDS:
            if query == "M1":
                for sql in render(ROOT / "queries/duckdb/M1.setup.sql", platform="duckdb", schema=schema):
                    adapter.execute(sql)
                adapter.execute(query_sql("duckdb", "M1", schema))
                result = adapter.execute(query_sql("duckdb", "M1.verify", schema))
            else:
                result = adapter.execute(query_sql("duckdb", query, schema))
            if not result.rows:
                columns = [pa.array([], type=pa.null()) for _ in result.columns]
            else:
                columns = [
                    pa.array([int(v) if name.endswith("_sum") and v is not None else v for v in values])
                    for name, values in zip(result.columns, zip(*result.rows, strict=True), strict=True)
                ]
            answers.save(query, pa.table(columns, names=result.columns))
            print(f"{query}: {len(result.rows):,} rows in {result.client_ms / 1000:.1f} s", flush=True)
    _atomic_write_text(answers.folder / "manifest.json", json.dumps(manifest, indent=2) + "\n")


def cmd_run(args: argparse.Namespace) -> None:
    if args.runs < 1:
        raise SystemExit("--runs must be at least 1")
    if args.timeout is not None and args.timeout <= 0:
        raise SystemExit("--timeout must be a positive number of seconds")
    platform, config, adapter = open_platform(args.platform, args.orders)
    variants = pick_variants(platform, args.variants)
    require_yes(platform, args.yes, "runs billable queries")
    answers = ExpectedAnswers(RESULTS / "expected" / scale_name(args.orders))
    only = args.queries.split(",") if args.queries else QUERY_IDS
    unknown_queries = [q for q in only if q not in QUERY_IDS]
    if unknown_queries:
        raise SystemExit(f"unknown query {', '.join(unknown_queries)}; choose from {', '.join(QUERY_IDS)}")
    for query in only:
        answers.load(query)  # fail before spending anything
    manifest = read_manifest(args.orders)
    published = RESULTS / "expected" / scale_name(args.orders) / "manifest.json"
    if published.exists():
        drift = manifest_differences(manifest, json.loads(published.read_text("utf-8")))
        if drift:
            raise SystemExit("local data does not match the published manifest:\n" + "\n".join(drift))
    context = public_context(config) | ({"note": args.note} if args.note else {})
    with adapter:
        for variant in variants:
            problems = verify(adapter, variant.schema, manifest)
            if problems:
                raise SystemExit("\n".join(problems))
        path = run_session(
            adapter,
            platform,
            variants,
            args.orders,
            answers,
            args.out,
            context,
            args.runs,
            args.seed,
            only,
            timeout_s=args.timeout,
            resume_from=Path(args.resume) if args.resume else None,
        )
    print(f"wrote {path}")
    bad = [r for r in read_csv(path.with_name(path.name.replace(".context.json", ".runs.csv"))) if r["answer"] != "ok"]
    if bad:
        cells = sorted({f"{r['variant']} {r['query_id']} ({r['answer']})" for r in bad})
        raise SystemExit(f"{len(bad)} runs failed or gave a wrong answer: {', '.join(cells)}")
    if adapter.metrics_lag != "none":
        print(f"next: `bench collect {args.platform}`. The history lags by {adapter.metrics_lag}.")


def cmd_collect(args: argparse.Namespace) -> None:
    if args.platform == "duckdb":
        raise SystemExit("DuckDB metrics are recorded inline during `bench run`.")
    refuse_cloud_in_ci(args.platform)
    paths = [
        p
        for p in sorted(args.out.glob("*.context.json"))
        if json.loads(p.read_text("utf-8"))["platform"] == args.platform
    ]
    if args.session:
        paths = [p for p in paths if p.name == f"{args.session}.context.json"]
    if not paths:
        raise SystemExit(f"no {args.platform} session found in {args.out}")
    with adapters.create(args.platform, load_config(args.platform)) as adapter:
        for path in paths:
            total, timed, metered = collect(adapter, path)
            print(f"{path.name.removesuffix('.context.json')}: {total} statements, {timed} timed, {metered} metered")


def cmd_plans(args: argparse.Namespace) -> None:
    platform, _, adapter = open_platform(args.platform, args.orders)
    require_yes(platform, args.yes, "clones tables for M1.setup and runs billable EXPLAIN statements")
    with adapter:
        for variant in pick_variants(platform, args.variants):
            folder = RESULTS / "plans" / args.platform / scale_name(args.orders) / variant.name
            folder.mkdir(parents=True, exist_ok=True)
            if "M1" not in variant.skip:
                setup_sql = ROOT / "queries" / args.platform / "M1.setup.sql"
                for sql in render(setup_sql, platform=args.platform, schema=variant.schema):
                    adapter.execute(sql)
            for query in QUERY_IDS:
                if query not in variant.skip:
                    text, extension = adapter.explain(query_sql(args.platform, query, variant.schema, variant.name))
                    (folder / f"{query}.{extension}").write_text(text.rstrip() + "\n", encoding="utf-8", newline="\n")
            print(f"wrote {folder}")


def cmd_report(args: argparse.Namespace) -> None:
    path, built = RESULTS / "summary.md", build_summary(RESULTS / "raw")
    if not args.check:
        path.write_text(built, encoding="utf-8", newline="\n")
        print(f"wrote {path}")
        return
    committed = path.read_text("utf-8") if path.exists() else ""
    if committed != built:
        sys.stdout.writelines(
            difflib.unified_diff(
                committed.splitlines(True), built.splitlines(True), "committed summary.md", "rebuilt from raw"
            )
        )
        raise SystemExit("results/summary.md does not match results/raw/. Run `bench report`.")
    print("results/summary.md matches results/raw/")


def cmd_chart(args: argparse.Namespace) -> None:
    from harness.chart import draw

    for session in load_sessions(RESULTS / "raw"):
        path = RESULTS / "charts" / f"{session.name}.png"
        draw(session, path)
        print(f"wrote {path}")


def cmd_teardown(args: argparse.Namespace) -> None:
    platform, config, adapter = open_platform(args.platform, args.orders)
    base = ROOT / "platforms" / args.platform
    scale = scale_name(args.orders)
    if args.all:
        script = base / "teardown_all.sql"
        if not script.exists():
            if (base / "teardown.sql").exists():
                raise SystemExit(
                    f"--all is not supported on {platform.label}; omit --all to remove {scale} only, "
                    "and remove shared workspace items manually"
                )
            raise SystemExit(f"nothing to remove on {platform.label}; delete {data_folder(args.orders)} yourself")
    else:
        script = base / "teardown.sql"
        if not script.exists():
            raise SystemExit(f"nothing to remove on {platform.label}; delete {data_folder(args.orders)} yourself")
    statements = render(script, platform=args.platform, **teardown_values(args.platform, config, args.orders))
    if args.all:
        print(f"WARNING: --all removes cross-scale objects on {platform.label}, not just {scale}.")
    print("\n".join(statements))
    if not args.yes:
        raise SystemExit("nothing was removed; add --yes to run the statements above")
    with adapter:
        if args.all and hasattr(adapter, "verify_benchmark_owned"):
            adapter.verify_benchmark_owned()
        for sql in statements:
            adapter.execute(sql)


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(prog="bench", description=__doc__)
    commands = root.add_subparsers(required=True, metavar="command")

    def add(name: str, function, text: str, platform: bool = True, orders: bool = True) -> argparse.ArgumentParser:
        command = commands.add_parser(name, help=text, description=text)
        command.set_defaults(function=function)
        if platform:
            command.add_argument("platform", choices=PLATFORMS)
        if orders:
            command.add_argument(
                "--orders",
                type=parse_orders,
                default=parse_orders("1m"),
                help="data size, such as 1m or 100m (default: 1m)",
            )
        return command

    def add_out(command: argparse.ArgumentParser) -> None:
        command.add_argument("--out", type=Path, default=RESULTS / "raw", help="folder for raw measurements")

    generate_ = add("generate", cmd_generate, "Write the Parquet files.", platform=False)
    generate_.add_argument("--chunks", type=int, help="files for orders (default: one per million, at least 10)")
    generate_.add_argument("--workers", type=int, default=2, help="processes; each needs about 300 MB")
    add("expected", cmd_expected, "Compute the expected answers with DuckDB. Load DuckDB first.", platform=False)
    load = add("load", cmd_load, "Upload, create the tables, check them and build the tuned design.")
    load.add_argument("--variants", help="comma-separated designs (default: all that need no manual step)")
    load.add_argument("--skip-setup", action="store_true", help="do not run setup.sql")
    load.add_argument("--yes", action="store_true", help="confirm that cloud uploads and billable DDL may run")
    add_out(load)
    run = add("run", cmd_run, "Run the benchmark and check every answer.")
    run.add_argument("--variants", help="comma-separated designs")
    run.add_argument("--queries", help="comma-separated query ids")
    run.add_argument("--runs", type=int, default=MEASURED_RUNS, help="measured runs per query (default: 7)")
    run.add_argument("--seed", type=int, help="fix the random order")
    run.add_argument("--timeout", type=int, help="per-query timeout in seconds")
    run.add_argument("--resume", help="path to an interrupted session context.json to resume")
    run.add_argument("--note", help="anything a reader must know, printed under the results")
    run.add_argument("--yes", action="store_true", help="confirm that billable queries may run")
    add_out(run)
    collect_ = add("collect", cmd_collect, "Read server-side timings and metering. Repeatable.", orders=False)
    collect_.add_argument("--session", help="one session (default: all of this platform)")
    add_out(collect_)
    plans = add("plans", cmd_plans, "Save the query plans of each design.")
    plans.add_argument("--variants", help="comma-separated designs")
    plans.add_argument("--yes", action="store_true", help="confirm that billable plan/setup statements may run")
    report = add("report", cmd_report, "Rebuild results/summary.md.", platform=False, orders=False)
    report.add_argument("--check", action="store_true", help="fail if the committed file differs")
    add("chart", cmd_chart, "Draw one chart per session.", platform=False, orders=False)
    teardown = add("teardown", cmd_teardown, "Remove what the benchmark created on a platform.")
    teardown.add_argument(
        "--all", action="store_true", help="remove cross-scale resources (database, warehouse, monitor, shared files)"
    )
    teardown.add_argument("--yes", action="store_true", help="confirm the removal")
    return root


def main() -> None:
    args = parser().parse_args()
    args.function(args)


if __name__ == "__main__":
    main()
