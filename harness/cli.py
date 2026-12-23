"""The `bench` command."""

from __future__ import annotations

import argparse
import difflib
import json
import os
import sys
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa

from generator.generate import CONTROL_KEY, Scale, generate
from harness import adapters
from harness.adapters.base import Adapter
from harness.answers import ExpectedAnswers
from harness.config import load_config, public_context
from harness.report import build_summary, load_sessions
from harness.runner import (
    MEASURED_RUNS,
    CsvLog,
    ResumeError,
    Run,
    SessionStopped,
    StoredSession,
    check_same,
    collect,
    load_resume,
    read_csv,
    run_session,
    schedule,
    session_settings,
    settle,
    steps_to_resume,
    utc_now,
)
from harness.sqlfiles import (
    PLATFORMS,
    QUERY_IDS,
    ROOT,
    Platform,
    Variant,
    load_platform,
    query_sql,
    render,
    scale_name,
    template_statements,
)

RESULTS = ROOT / "results"
DEFAULT_ORDERS = 1_000_000
EXTRAS = {
    "snowflake": "snowflake",
    "databricks": "databricks",
    "azure": "fabric",
    "pyodbc": "fabric",
    "matplotlib": "charts",
}
# Same limit as harness/adapters/databricks.py, checked here so that a bad --timeout costs no connection.
LONGEST_TIMEOUT_SECONDS = {"databricks": 172_800}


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
    if value % 1_000:  # folders and schemas are named by thousands, so 100,500 would mean the 100k data
        raise argparse.ArgumentTypeError(f"{text!r} is not a whole number of thousands")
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
    try:
        platform = load_platform(name, orders, config)
    except KeyError as error:  # a schema name needs a config value that is not there
        raise SystemExit(f"[{name}] in the config needs {error.args[0]}") from None
    return platform, config, adapters.create(name, config)


def teardown_values(platform_name: str, config: dict, orders: int) -> dict[str, str]:
    required = {
        "snowflake": ("database", "warehouse"),
        "databricks": ("catalog",),
        "fabric": ("warehouse", "lakehouse"),
    }.get(platform_name, ())
    missing = [key for key in required if key not in config]
    if missing:
        raise SystemExit(f"[{platform_name}] needs {', '.join(missing)} for teardown")
    values = {"scale": scale_name(orders)}
    for key in required:
        values[key] = str(config[key])
    return values


def adapter_text(text: str, config: dict) -> str:
    """Fill in the {warehouse}-style names of a warning or reminder."""
    try:
        return text.format_map(config)
    except KeyError as error:
        raise SystemExit(f"the config needs {error.args[0]}") from None


@contextmanager
def refusals_in_one_line(adapter: Adapter) -> Iterator[None]:
    """Adapters refuse unsafe work with RuntimeError. That is an answer for the user, not a crash."""
    try:
        yield
    except RuntimeError as error:
        raise SystemExit(adapter.redact(str(error))) from None


def read_manifest(orders: int) -> dict:
    path = data_folder(orders) / "parquet" / "manifest.json"
    if not path.exists():
        raise SystemExit(f"{path} is missing. Run `bench generate --orders {scale_name(orders)}` first.")
    manifest = json.loads(path.read_text("utf-8"))
    if manifest["orders"] != orders:  # two sizes can share a folder name: 100,500 orders are also "100k"
        raise SystemExit(f"{path} holds {manifest['orders']:,} orders, not the {orders:,} that were asked for")
    return manifest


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


def require_published_data(manifest: dict, orders: int) -> None:
    """Stop when this size has published fingerprints and the local files are not that data set."""
    published = RESULTS / "expected" / scale_name(orders) / "manifest.json"
    if published.exists():
        drift = manifest_differences(manifest, json.loads(published.read_text("utf-8")))
        if drift:
            raise SystemExit("local data does not match the published manifest:\n" + "\n".join(drift))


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


def verify_loaded(adapter: Adapter, schema: str, manifest: dict) -> list[str]:
    """Like `verify`, for a command that does not load the tables itself."""
    try:
        return verify(adapter, schema, manifest)
    except Exception as error:
        reason = adapter.redact(" ".join(str(error).split()))[:300]
        raise SystemExit(f"cannot check the tables in {schema}; run `bench load` first ({reason})") from None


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

    def save_context(status: str) -> None:
        context["status"] = status
        _atomic_write_text(out / f"{session}.context.json", json.dumps(context, indent=2) + "\n")

    out.mkdir(parents=True, exist_ok=True)
    with CsvLog(out / f"{session}.runs.csv", Run) as log:
        save_context("running")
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
                            run_id,
                            variant.name,
                            f"S{number:02d}",
                            "build",
                            0,
                            began,
                            statement_id,
                            client_ms,
                            None,
                            answer,
                            summary,
                        )
                    )
                print(f"  {client_ms / 1000:8.2f} s  {summary}", flush=True)
            status = "ok"
        finally:
            save_context(status)


def pick_variants(platform: Platform, names: str | None) -> list[Variant]:
    if not names:
        return [v for v in platform.variants.values() if not v.manual]
    chosen = list(dict.fromkeys(names.split(",")))  # a design named twice would double its runs
    unknown = set(chosen) - set(platform.variants)
    if unknown:
        raise SystemExit(f"unknown design {', '.join(sorted(unknown))}; choose from {', '.join(platform.variants)}")
    return [platform.variants[name] for name in chosen]


def pick_queries(names: str | None) -> list[str] | None:
    if not names:
        return None
    unknown = [q for q in names.split(",") if q not in QUERY_IDS]
    if unknown:
        raise SystemExit(f"unknown query {', '.join(unknown)}; choose from {', '.join(QUERY_IDS)}")
    return [q for q in QUERY_IDS if q in names.split(",")]


# --- commands -------------------------------------------------------------------------------------------


def cmd_generate(args: argparse.Namespace) -> None:
    if args.workers < 1:
        raise SystemExit("--workers must be at least 1")
    chunks = args.chunks or max(10, args.orders // 1_000_000)
    out = data_folder(args.orders) / "parquet"
    try:
        Scale(args.orders, chunks)
    except ValueError as error:
        raise SystemExit(str(error)) from None
    try:
        manifest = generate(out, args.orders, chunks, args.workers)
    except FileExistsError as error:
        raise SystemExit(str(error)) from None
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
            if adapter.setup_warning:
                print(f"WARNING: {adapter_text(adapter.setup_warning, config)}", flush=True)
            with refusals_in_one_line(adapter):
                for sql in render(setup, platform=args.platform, **adapter.script_values()):
                    adapter.execute(sql)
        with refusals_in_one_line(adapter):
            adapter.preflight()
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
    require_published_data(manifest, args.orders)
    with adapter:
        problems = verify_loaded(adapter, schema, manifest)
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


def run_options(
    args: argparse.Namespace, platform: Platform, stored: StoredSession | None
) -> tuple[list[Variant], list[str], int, int | None, int | None]:
    """Designs, queries, measured runs, seed and timeout. A resumed session supplies what was not given."""
    old = stored.context if stored else None
    if old:
        check_same(old, {"platform": platform.name, "orders": args.orders})
    chosen = {v.name: v.compare_to for v in pick_variants(platform, args.variants)}
    names = settle(old, "variants", chosen if args.variants else None, chosen)
    return (
        pick_variants(platform, ",".join(names)),
        settle(old, "queries", pick_queries(args.queries), list(QUERY_IDS)),
        settle(old, "measured_runs", args.runs, MEASURED_RUNS),
        settle(old, "order_seed", args.seed, None),
        settle(old, "timeout_s", args.timeout, None),
    )


def cmd_run(args: argparse.Namespace) -> None:
    try:
        _run(args)
    except ResumeError as error:
        raise SystemExit(f"cannot resume {args.resume}: {error}") from None
    except SessionStopped as error:
        raise SystemExit(str(error)) from None


def _run(args: argparse.Namespace) -> None:
    if args.runs is not None and args.runs < 1:
        raise SystemExit("--runs must be at least 1")
    if args.timeout is not None and args.timeout <= 0:
        raise SystemExit("--timeout must be a positive number of seconds")
    longest = LONGEST_TIMEOUT_SECONDS.get(args.platform)
    if args.timeout and longest and args.timeout > longest:
        raise SystemExit(f"--timeout can be at most {longest} seconds on {args.platform}")
    stored = load_resume(Path(args.resume)) if args.resume else None
    args.orders = settle(stored.context if stored else None, "orders", args.orders, DEFAULT_ORDERS)
    platform, config, adapter = open_platform(args.platform, args.orders)
    variants, only, measured, seed, timeout_s = run_options(args, platform, stored)
    require_yes(platform, args.yes, "runs billable queries")
    context = public_context(config) | ({"note": args.note} if args.note else {})
    if stored:  # before connecting, because connecting can already start paid compute
        settings = session_settings(platform, variants, args.orders, measured, seed, only, timeout_s)
        steps_to_resume(stored, settings, context, schedule(variants, measured, seed, only))
    answers = ExpectedAnswers(RESULTS / "expected" / scale_name(args.orders))
    try:
        for query in only:
            answers.load(query)  # fail before spending anything
    except FileNotFoundError as error:
        raise SystemExit(str(error)) from None
    manifest = read_manifest(args.orders)
    require_published_data(manifest, args.orders)
    with adapter:
        with refusals_in_one_line(adapter):
            adapter.preflight(variants)
        if stored:
            check_same(stored.context, adapter.context())
        for variant in variants:
            problems = verify_loaded(adapter, variant.schema, manifest)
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
            measured,
            seed,
            only,
            timeout_s=timeout_s,
            resume_from=stored.path if stored else None,
        )
    print(f"wrote {path}")
    if json.loads(path.read_text("utf-8"))["status"] != "ok":  # a failed warm-up that was repeated does not count
        runs = read_csv(path.with_name(path.name.replace(".context.json", ".runs.csv")))
        bad = [r for r in runs if r["answer"] != "ok"]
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
    failed = []
    with adapters.create(args.platform, load_config(args.platform)) as adapter:
        for path in paths:
            session = path.name.removesuffix(".context.json")
            try:
                total, timed, metered = collect(adapter, path)
            except Exception as error:  # one expired or damaged session must not block the others
                failed.append(session)
                print(f"{session}: not collected: {adapter.redact(' '.join(str(error).split()))}")
                continue
            print(f"{session}: {total} statements, {timed} timed, {metered} metered")
    if failed:
        raise SystemExit(f"{len(failed)} of {len(paths)} sessions were not collected: {', '.join(failed)}")


def save_plans(adapter: Adapter, platform: str, variant: Variant, folder: Path) -> None:
    if "M1" not in variant.skip:
        for sql in render(ROOT / "queries" / platform / "M1.setup.sql", platform=platform, schema=variant.schema):
            adapter.execute(sql)
    for query in QUERY_IDS:
        if query not in variant.skip:
            text, extension = adapter.explain(query_sql(platform, query, variant.schema, variant.name))
            text = adapter.redact(text).rstrip() + "\n"  # plans are published
            (folder / f"{query}.{extension}").write_text(text, encoding="utf-8", newline="\n")


def cmd_plans(args: argparse.Namespace) -> None:
    platform, _, adapter = open_platform(args.platform, args.orders)
    require_yes(platform, args.yes, "clones tables for M1.setup and runs billable EXPLAIN statements")
    variants = pick_variants(platform, args.variants)
    with adapter:
        with refusals_in_one_line(adapter):
            adapter.preflight(variants)
        for variant in variants:
            folder = RESULTS / "plans" / args.platform / scale_name(args.orders) / variant.name
            folder.mkdir(parents=True, exist_ok=True)
            try:
                save_plans(adapter, args.platform, variant, folder)
            except Exception as error:
                reason = adapter.redact(" ".join(str(error).split()))[:300]
                raise SystemExit(f"cannot save the plans of {variant.name}; is it loaded? ({reason})") from None
            print(f"wrote {folder}")


def cmd_report(args: argparse.Namespace) -> None:
    path, built = RESULTS / "summary.md", build_summary(RESULTS / "raw")
    if not args.check:
        _atomic_write_text(path, built)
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
    from harness.chart import NothingToPlot, draw

    for session in load_sessions(RESULTS / "raw"):
        path = RESULTS / "charts" / f"{session.name}.png"
        try:
            draw(session, path)
        except NothingToPlot as error:
            print(f"skipped {error}")
            continue
        print(f"wrote {path}")


def _step(*argv: str) -> None:
    """Run another bench command exactly as a user would type it."""
    print(f"\n== bench {' '.join(argv)}", flush=True)
    args = parser().parse_args(argv)
    args.function(args)


def cmd_auto(args: argparse.Namespace) -> None:
    local = args.platform == "duckdb"
    platform, _, _ = open_platform(args.platform, args.orders)  # a config mistake shows before the long steps
    require_yes(platform, args.yes, "uploads files, runs billable DDL and runs billable queries")
    size = ("--orders", str(args.orders))
    build = ROOT / "build"  # ignored by Git: a laptop's timings are published only on request
    out = ("--out", str(args.out or (build if local else RESULTS / "raw")))
    yes = () if local else ("--yes",)
    if not (data_folder(args.orders) / "parquet" / "manifest.json").exists():
        _step("generate", *size)
    expected = RESULTS / "expected" / scale_name(args.orders)
    if not all((expected / name).exists() for name in ("manifest.json", *(f"{q}.parquet" for q in QUERY_IDS))):
        _step("load", "duckdb", *size, "--variants", "baseline", "--out", str(build))
        _step("expected", *size)
    _step("load", args.platform, *size, *out, *yes)
    _step("run", args.platform, *size, *out, *yes, *(("--runs", str(args.runs)) if args.runs is not None else ()))


def cmd_publish(args: argparse.Namespace) -> None:
    contexts = [json.loads(p.read_text("utf-8")) for p in sorted((RESULTS / "raw").glob("*.context.json"))]
    measured = {context["platform"] for context in contexts}
    failed = []
    for name in PLATFORMS:
        if name in measured and name != "duckdb":
            try:
                _step("collect", name)
            except SystemExit as error:  # the report still shows what the other platforms returned
                print(error)
                failed.append(name)
    _step("report")
    _step("chart")
    if failed:
        raise SystemExit(f"published without new metrics from: {', '.join(failed)}")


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
    for reminder in adapter.teardown_reminders:
        print(f"REMINDER: {adapter_text(reminder, config)}")
    if not args.yes:
        raise SystemExit("nothing was removed; add --yes to run the statements above")
    with adapter:
        if args.all:
            with refusals_in_one_line(adapter):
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
                default=DEFAULT_ORDERS,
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
    run.set_defaults(orders=None)  # so that a resumed session can supply it
    run.add_argument("--variants", help="comma-separated designs")
    run.add_argument("--queries", help="comma-separated query ids")
    run.add_argument("--runs", type=int, help=f"measured runs per query (default: {MEASURED_RUNS})")
    run.add_argument("--seed", type=int, help="fix the random order")
    run.add_argument("--timeout", type=int, help="per-query timeout in seconds")
    run.add_argument("--resume", help="context.json of an unfinished session; options left out keep its values")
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
    auto = add("auto", cmd_auto, "Do every step up to the measurements, and skip data and answers that exist.")
    auto.add_argument("--runs", type=int, help=f"measured runs per query (default: {MEASURED_RUNS})")
    auto.add_argument("--yes", action="store_true", help="confirm that cloud uploads and billable queries may run")
    auto.add_argument("--out", type=Path, help="raw measurements (default: results/raw, or build for DuckDB)")
    add(
        "publish",
        cmd_publish,
        "Collect metering for every measured platform, then rebuild the summary and the charts.",
        platform=False,
        orders=False,
    )
    teardown = add("teardown", cmd_teardown, "Remove what the benchmark created on a platform.")
    teardown.add_argument(
        "--all", action="store_true", help="remove cross-scale resources (database, warehouse, monitor, shared files)"
    )
    teardown.add_argument("--yes", action="store_true", help="confirm the removal")
    return root


def main() -> None:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):  # redirected output on Windows cannot encode every character
            stream.reconfigure(errors="backslashreplace")
    args = parser().parse_args()
    try:
        args.function(args)
    except ModuleNotFoundError as error:
        package = (error.name or "").split(".")[0]
        if package not in EXTRAS:
            raise
        raise SystemExit(f"{package} is not installed; run `uv sync --extra {EXTRAS[package]}`") from None


if __name__ == "__main__":
    main()
