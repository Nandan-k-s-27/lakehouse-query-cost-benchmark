"""The `bench` command."""

from __future__ import annotations

import argparse
import difflib
import os
import sys
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path

import pyarrow as pa

from generator.generate import Scale, generate
from harness import adapters
from harness.adapters.base import Adapter
from harness.answers import ExpectedAnswers
from harness.collect import collect
from harness.config import IDENTIFIER_KEYS, load_config, public_context
from harness.loading import build, manifest_differences, verify
from harness.records import context_paths, read_csv, read_json, runs_path, session_name, write_json, write_text
from harness.report import build_summary, load_sessions
from harness.resume import (
    ResumeError,
    StoredSession,
    check_same,
    load_resume,
    session_settings,
    settle,
    steps_to_resume,
)
from harness.runner import MEASURED_RUNS, run_session, schedule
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


def require_positive_runs(runs: int | None) -> None:
    if runs is not None and runs < 1:
        raise SystemExit("--runs must be at least 1")


def open_platform(name: str, orders: int) -> tuple[Platform, dict, Adapter]:
    refuse_cloud_in_ci(name)
    config = load_config(name)
    if name == "duckdb":
        config = {"database": str(data_folder(orders) / "bench.duckdb"), **config}
    return load_platform(name, orders, config), config, adapters.create(name, config)


def teardown_values(platform_name: str, config: dict, orders: int) -> dict[str, str]:
    return {"scale": scale_name(orders)} | {key: config[key] for key in IDENTIFIER_KEYS[platform_name]}


@contextmanager
def connected(adapter: Adapter) -> Iterator[None]:
    """`with adapter`, but a failed sign-in or a missing driver is one line."""
    with ExitStack() as stack:
        try:
            stack.enter_context(adapter)
        except ModuleNotFoundError:
            raise  # dispatch() names the extra to install
        except Exception as error:
            raise SystemExit(f"cannot connect: {adapter.describe(error)}") from None
        yield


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
    manifest = read_json(path)
    if manifest["orders"] != orders:  # two sizes can share a folder name: 100,500 orders are also "100k"
        raise SystemExit(f"{path} holds {manifest['orders']:,} orders, not the {orders:,} that were asked for")
    return manifest


def require_published_data(manifest: dict, orders: int) -> None:
    """Stop when this size has published fingerprints and the local files are not that data set."""
    published = RESULTS / "expected" / scale_name(orders) / "manifest.json"
    if published.exists():
        drift = manifest_differences(manifest, read_json(published))
        if drift:
            raise SystemExit("local data does not match the published manifest:\n" + "\n".join(drift))


def verify_loaded(adapter: Adapter, schema: str, manifest: dict) -> list[str]:
    """Like `verify`, for a command that does not load the tables itself."""
    try:
        return verify(adapter, schema, manifest)
    except Exception as error:
        reason = adapter.describe(error)
        raise SystemExit(f"cannot check the tables in {schema}; run `bench load` first ({reason})") from None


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
        problems = manifest_differences(manifest, read_json(published))
        if problems:
            raise SystemExit("this is not the published data set:\n" + "\n".join(problems))
        print("every row matches the published data set")


def cmd_load(args: argparse.Namespace) -> None:
    platform, config, adapter = open_platform(args.platform, args.orders)
    require_yes(platform, args.yes, "uploads files and runs billable DDL")
    manifest = read_manifest(args.orders)
    variants = pick_variants(platform, args.variants)
    with connected(adapter):
        setup = ROOT / "platforms" / args.platform / "setup.sql"
        if setup.exists() and not args.skip_setup:
            if adapter.setup_warning:
                print(f"WARNING: {adapter.setup_warning.format_map(config)}", flush=True)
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
    with connected(adapter):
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
    write_json(answers.folder / "manifest.json", manifest)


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


def _run(args: argparse.Namespace) -> None:
    require_positive_runs(args.runs)
    if args.timeout is not None and args.timeout <= 0:
        raise SystemExit("--timeout must be a positive number of seconds")
    stored = load_resume(Path(args.resume)) if args.resume else None
    args.orders = settle(stored.context if stored else None, "orders", args.orders, DEFAULT_ORDERS)
    platform, config, adapter = open_platform(args.platform, args.orders)
    longest = adapter.longest_timeout_s
    if args.timeout and longest and args.timeout > longest:
        raise SystemExit(f"--timeout can be at most {longest} seconds on {args.platform}")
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
    with connected(adapter):
        with refusals_in_one_line(adapter):
            adapter.preflight(variants)
        if stored:
            check_same(stored.context, adapter.context())
        for variant in variants:
            problems = verify_loaded(adapter, variant.schema, manifest)
            if problems:
                raise SystemExit("\n".join(problems))
        with refusals_in_one_line(adapter):  # such as a result cache that is on, or three failures in a row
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
    if read_json(path)["status"] != "ok":  # a failed warm-up that was repeated does not count
        runs = read_csv(runs_path(path))
        bad = [r for r in runs if r["answer"] != "ok"]
        cells = sorted({f"{r['variant']} {r['query_id']} ({r['answer']})" for r in bad})
        raise SystemExit(f"{len(bad)} runs failed or gave a wrong answer: {', '.join(cells)}")
    if adapter.metrics_lag != "none":
        print(f"next: `bench collect {args.platform}`. The history lags by {adapter.metrics_lag}.")


def cmd_collect(args: argparse.Namespace) -> None:
    if args.platform == "duckdb":
        raise SystemExit("DuckDB metrics are recorded inline during `bench run`.")
    refuse_cloud_in_ci(args.platform)
    paths = [p for p in context_paths(args.out) if read_json(p)["platform"] == args.platform]
    if args.session:
        paths = [p for p in paths if session_name(p) == args.session]
    if not paths:
        raise SystemExit(f"no {args.platform} session found in {args.out}")
    failed = []
    adapter = adapters.create(args.platform, load_config(args.platform))
    with connected(adapter):
        for path in paths:
            session = session_name(path)
            try:
                total, timed, metered = collect(adapter, path)
            except Exception as error:  # one expired or damaged session must not block the others
                failed.append(session)
                print(f"{session}: not collected: {adapter.describe(error)}")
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
    with connected(adapter):
        with refusals_in_one_line(adapter):
            adapter.preflight(variants)
        for variant in variants:
            folder = RESULTS / "plans" / args.platform / scale_name(args.orders) / variant.name
            folder.mkdir(parents=True, exist_ok=True)
            try:
                save_plans(adapter, args.platform, variant, folder)
            except Exception as error:
                reason = adapter.describe(error)
                raise SystemExit(f"cannot save the plans of {variant.name}; is it loaded? ({reason})") from None
            print(f"wrote {folder}")


def cmd_report(args: argparse.Namespace) -> None:
    path, built = RESULTS / "summary.md", build_summary(RESULTS / "raw")
    if not args.check:
        write_text(path, built)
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
    dispatch(parser().parse_args(argv))


def cmd_auto(args: argparse.Namespace) -> None:
    require_positive_runs(args.runs)
    local = args.platform == "duckdb"
    platform, _, _ = open_platform(args.platform, args.orders)  # a config mistake shows before the long steps
    require_yes(platform, args.yes, "uploads files, runs billable DDL and runs billable queries")
    size = ("--orders", str(args.orders))
    build = ROOT / "build"  # ignored by Git: a laptop's timings are published only on request
    out = ("--out", str(args.out or (build if local else RESULTS / "raw")))
    yes = () if local else ("--yes",)
    if not (data_folder(args.orders) / "parquet" / "manifest.json").exists():
        _step("generate", *size)
    require_published_data(read_manifest(args.orders), args.orders)  # before paying for the load of wrong data
    expected = RESULTS / "expected" / scale_name(args.orders)
    if not all((expected / name).exists() for name in ("manifest.json", *(f"{q}.parquet" for q in QUERY_IDS))):
        _step("load", "duckdb", *size, "--variants", "baseline", "--out", str(build))
        _step("expected", *size)
    _step("load", args.platform, *size, *out, *yes)
    _step("run", args.platform, *size, *out, *yes, *(("--runs", str(args.runs)) if args.runs is not None else ()))


def cmd_publish(args: argparse.Namespace) -> None:
    measured = {read_json(path)["platform"] for path in context_paths(RESULTS / "raw")}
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
    folder = ROOT / "platforms" / args.platform
    scale = scale_name(args.orders)
    script = folder / ("teardown_all.sql" if args.all else "teardown.sql")
    if not script.exists():
        if (folder / "teardown.sql").exists():
            raise SystemExit(
                f"--all is not supported on {platform.label}; omit --all to remove {scale} only, "
                "and remove shared workspace items manually"
            )
        raise SystemExit(f"nothing to remove on {platform.label}; delete {data_folder(args.orders)} yourself")
    statements = render(script, platform=args.platform, **teardown_values(args.platform, config, args.orders))
    if args.all:
        print(f"WARNING: --all removes cross-scale objects on {platform.label}, not just {scale}.")
    print("\n".join(statements))
    for reminder in adapter.teardown_reminders:
        print(f"REMINDER: {reminder.format_map(config)}")
    if not args.yes:
        raise SystemExit("nothing was removed; add --yes to run the statements above")
    with connected(adapter):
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


def dispatch(args: argparse.Namespace) -> None:
    try:
        args.function(args)
    except ModuleNotFoundError as error:
        package = (error.name or "").split(".")[0]
        if package not in EXTRAS:
            raise
        raise SystemExit(f"{package} is not installed; run `uv sync --extra {EXTRAS[package]}`") from None


def main() -> None:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):  # redirected output on Windows cannot encode every character
            stream.reconfigure(errors="backslashreplace")
    dispatch(parser().parse_args())


if __name__ == "__main__":
    main()
