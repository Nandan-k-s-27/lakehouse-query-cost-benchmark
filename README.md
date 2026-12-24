# Same eight queries, three platforms: a reproducible cost and performance benchmark

[![ci](https://github.com/Nandan-k-s-27/lakehouse-query-cost-benchmark/actions/workflows/ci.yml/badge.svg)](https://github.com/Nandan-k-s-27/lakehouse-query-cost-benchmark/actions/workflows/ci.yml)
[![security](https://github.com/Nandan-k-s-27/lakehouse-query-cost-benchmark/actions/workflows/security.yml/badge.svg)](https://github.com/Nandan-k-s-27/lakehouse-query-cost-benchmark/actions/workflows/security.yml)
[![licence: MIT](https://img.shields.io/badge/licence-MIT-blue.svg)](LICENSE)

What do eight analytical queries over 100 million skewed orders cost on Snowflake, Databricks and Microsoft Fabric, before and after physical tuning? This repository generates the data, runs the queries, checks every answer and reads the cost from each platform's own metering.

It does not rank vendors, and it is not a TPC benchmark.

> **Status, 24 December 2026: the cloud platforms have not been measured yet.** The generator, queries, harness and report work end to end on DuckDB. The Snowflake, Databricks and Fabric adapters are tested against fake drivers only and have not connected to a real account. [results/summary.md](results/summary.md) shows a dash wherever no measurement exists.

**Contents:** [Try it locally](#try-it-locally) · [How it works](#how-it-works) · [Queries and data](#the-queries-and-the-data) · [Run a cloud platform](#run-a-cloud-platform) · [Commands](#commands) · [Interrupted sessions](#interrupted-sessions) · [Trust](#what-stops-a-wrong-number-from-being-published) · [Results](#what-i-measured-so-far) · [Automation](#automation) · [Development](#development) · [Troubleshooting](#troubleshooting)

## Try it locally

You need [uv](https://docs.astral.sh/uv/), which also installs Python 3.13. This uses 1 million orders, about 110 MB of disk and no cloud account.

```bash
uv sync
uv run bench auto duckdb --orders 1m
```

`bench auto` does every step in order, and skips data and answers that already exist:

1. generate the Parquet files, and check their rows against the published fingerprints
2. load both physical designs, and check their totals
3. run eight queries on two designs, once to warm up and seven times to measure, and check all 128 answers

The measurements go to `build/`, which Git ignores. To do the steps yourself:

```bash
uv run bench generate --orders 1m
uv run bench load duckdb --orders 1m --out build
uv run bench run duckdb --orders 1m --out build
```

## How it works

```mermaid
flowchart LR
  G["Generator<br/>fixed seed"] --> F[("Parquet files<br/>100M orders")]
  F --> SF["Snowflake"]
  F --> DB["Databricks"]
  F --> FA["Fabric Warehouse"]
  F --> DU["DuckDB<br/>expected answers"]
  H["Harness<br/>random order, 1 + 7 runs"] --> SF & DB & FA
  DU --> H
  SF & DB & FA --> M[("results/raw<br/>one row per run")]
  M --> R["results/summary.md<br/>and charts"]
```

Each physical design lives in its own schema (`baseline_100m`, `clustered_100m`), so the SQL is the same before and after. Both designs run in the same shuffled rounds, so a slow period on the platform affects both.

| Folder | Content |
|---|---|
| `generator/` | Writes the five tables as Parquet, from a fixed seed |
| `harness/` | The `bench` command |
| `harness/adapters/` | One module per platform: connect, upload, run, cancel, read metering |
| `queries/<platform>/` | The eight queries in each dialect |
| `platforms/<platform>/` | Setup, load, tuning and teardown scripts, and the list of designs |
| `config/` | An example of the private configuration file |
| `results/raw/` | One row per run, and one context file per session. Everything else is derived from it |
| `results/expected/` | The right answer to every query, and a fingerprint of every table |
| `results/plans/`, `results/charts/` | Query plans and charts |
| `docs/` | [Method](docs/method.md), [tuning log](docs/tuning-log.md), [write-up](docs/writeup.md) and [audit](docs/audit/report.md) |

Inside `harness/`: `cli.py` reads the command line, `loading.py` builds and checks tables, `runner.py` measures, `resume.py` continues a stopped session, `collect.py` reads metering, `report.py`, `stats.py` and `chart.py` present it, `answers.py` compares results, `records.py` defines the files of a session, and `sqlfiles.py` finds and fills in SQL.

## The queries and the data

| Id | Question | What it stresses |
|---|---|---|
| A1 | Revenue by month and status | Full scan |
| A2 | Distinct customers per month | Memory for distinct counts |
| A3 | Revenue by product for one week | File skipping |
| W1 | Top 10 products per month | Ranking after aggregation |
| W2 | Days between consecutive orders per customer | Large sort with skew |
| J1 | Revenue by segment and category | Star join |
| J2 | Revenue by the city the customer had at order time | Range join on validity dates |
| M1 | Apply 1 million changes | Merge and file rewriting |

| Table | Rows at 100m | Notes |
|---|---:|---|
| `orders` | 100,000,000 | Two years. The busiest 1% of customers place about 21.5% of the orders |
| `customers` | 5,000,000 | Segment and current city |
| `customer_history` | about 8,000,000 | One to three address versions per customer |
| `products` | 50,000 | 12 categories |
| `orders_delta` | 1,000,000 | 80% updates and 20% inserts, for M1 |

Two designs are compared on every platform: `baseline`, as loaded, and `clustered`, sorted or clustered by order date. These extra designs run only when `--variants` names them:

| Platform | Design | Tests |
|---|---|---|
| Snowflake | `search_optimization` | Search optimization. Needs Enterprise edition |
| Databricks | `statistics` | `ANALYZE TABLE` on every table |
| Databricks | `broadcast_join`, `shuffle_join` | A join hint in J1 and J2 |
| Fabric | `lakehouse_vorder` against `lakehouse_plain` | V-Order. Run `platforms/fabric/lakehouse_vorder.py` in a Fabric notebook first |

## Run a cloud platform

**This costs money.** Every command that can start paid work refuses to run without `--yes`.

### 1. Install and sign in

Install only the extras you need, such as `uv sync --extra snowflake --extra charts`, or everything with `uv sync --all-extras`. Sign-in uses each vendor's own profile, so no password or token belongs in this repository.

| Platform | Needs |
|---|---|
| Snowflake | A named connection in `~/.snowflake/connections.toml`. The first load needs `ACCOUNTADMIN`, because it creates a resource monitor. Alternatively, an admin runs `platforms/snowflake/setup.sql`, and you load with `--skip-setup` |
| Databricks | A profile in `~/.databrickscfg`, one SQL warehouse and a Unity Catalog catalog you can write to |
| Fabric | A warehouse and a lakehouse in one workspace, `az login`, and ODBC Driver 18 for SQL Server |

### 2. Configure

Copy `config/bench.example.toml` to `config/bench.toml`, which Git ignores, and fill in the platform's section. Read the unit price on the day you run: the price and its source are stored with every session. A missing or misspelled key is reported by name before anything connects.

### 3. Check what the setup changes

| Platform | Effect and protection |
|---|---|
| Snowflake | Creates an X-Small warehouse that suspends after a minute, and a monitor that suspends it at `credit_quota`. The benchmark refuses a warehouse that it did not create or that has another size, and warns when it sees no monitor |
| Databricks | Creates a `bench_files` schema and volume. It uses your warehouse as it is, so set its size and auto-stop first |
| Fabric | **Turns result caching off for everyone who uses the warehouse.** Use a dedicated one. The capacity costs money until you pause it |

### 4. Run

Try the whole path at 1 million orders first, because that costs little:

```bash
uv run bench auto snowflake --orders 1m --out build --yes
```

The full size needs about 10 GB of disk for the files, and several GB of free memory to compute the expected answers:

```bash
uv run bench auto snowflake --orders 100m --yes    # generate, compute answers, upload, load, measure
uv run bench publish                               # the next day, because metering lags
uv run bench plans snowflake --orders 100m --yes   # optional: save the query plans
```

`bench publish` collects the metering of every measured platform, then rebuilds the summary and the charts. It can be repeated: it adds what has arrived since, and keeps what a platform's history no longer has.

### 5. Clean up

```bash
uv run bench teardown snowflake --orders 100m          # prints the statements, removes nothing
uv run bench teardown snowflake --orders 100m --yes    # removes the tables of this size
uv run bench teardown snowflake --orders 100m --all    # also the database, the warehouse and the monitor; needs --yes too
```

`--all` first checks that the benchmark created what it is about to drop. On Fabric, delete the uploaded files and pause the capacity yourself; the command reminds you.

## Commands

Add `--help` to any command for all its options. `<platform>` is `duckdb`, `snowflake`, `databricks` or `fabric`.

| Command | What it does | Billable |
|---|---|---|
| `bench auto <platform>` | Every step up to the measurements, skipping data and answers that exist | yes |
| `bench publish` | `collect` for every measured platform, then `report` and `chart` | small |
| `bench generate` | Write the Parquet files | no |
| `bench expected` | Compute the right answers with DuckDB, once per size | no |
| `bench load <platform>` | Upload, create the tables, check them, build the tuned design | yes |
| `bench run <platform>` | Measure, and check every answer | yes |
| `bench collect <platform>` | Read server-side timings and metering | small |
| `bench plans <platform>` | Save the query plans | yes |
| `bench report` | Rebuild `results/summary.md`; `--check` only compares | no |
| `bench chart` | Draw one chart per session | no |
| `bench teardown <platform>` | Print the statements that remove the tables, and run them with `--yes` | yes |

Useful options of `bench run`:

| Option | Meaning |
|---|---|
| `--orders 1m` | Data size, in whole thousands, such as `100k`, `1m` or `100m` |
| `--runs 7` | Measured runs per query. With fewer than seven, the report gives no verdict |
| `--queries A1,A3`, `--variants baseline,clustered` | Only part of the benchmark |
| `--timeout 600` | Seconds per statement. A statement that reaches it is a failed run |
| `--note "..."` | Something a reader must know, printed under the results |
| `--resume <context.json>` | Continue a stopped session |

DuckDB counts as local: it needs no `--yes`. Commands exit with 0 on success, 1 on a failure or refusal, and 2 on a wrong argument, so they can be used in scripts.

## Interrupted sessions

Ctrl+C cancels the running statement on the platform as well, and keeps every finished run. Continue with:

```bash
uv run bench run snowflake --yes --resume results/raw/<session>.context.json
```

The session continues only if everything that can change a time or a cost is the same: query text, designs, engine version, compute size, price and its source. Queries with runs left are warmed up again. A failed run is never repeated, because trying until it works would hide timeouts. The [method](docs/method.md#interrupted-sessions) has the details.

## What stops a wrong number from being published

- A result appears only if all measured runs are present, returned the right answer, missed the result cache and have a server-side time. Otherwise the table shows the reason.
- The harness asks the platform whether its result cache is off, and refuses to run if it is on.
- Loaded tables must match the generator's row counts, key sums, quantities and timestamp range.
- A change is called faster or slower only with at least seven runs of each design, and only if the 95% bootstrap interval of the ratio excludes 1.
- Fabric's metered cost is left out unless query acceleration is known to be off, because the billing rate differs.
- CI rebuilds `summary.md` from the raw files and fails if the committed copy differs.
- No cloud session can start in CI.

Two costs are reported. **Held cost** is run time multiplied by the price of the compute. **Metered cost** is what the platform attributes to the query. The [method](docs/method.md#cost) explains the formulas and why held cost misleads on Fabric.

## What I measured so far

Only a local DuckDB session at 1 million orders. Sorting orders by date cut A3's scan from 9 of 9 row groups to 1 of 9 ([before](results/plans/duckdb/1m/baseline/A3.txt), [after](results/plans/duckdb/1m/clustered/A3.txt)). That is a change in work, not in time.

![Median time and middle half of the runs for each query, before and after sorting. Most ranges overlap.](results/charts/duckdb-20261223T061646Z.png)

Seven of the eight queries showed no measurable change in time. The summary flags A2 as faster, but that is not evidence of a gain: the queries take a fraction of a second at this size, the laptop was busy, and eight unadjusted comparisons produce at least one false finding about a third of the time.

## Automation

| When | What runs |
|---|---|
| Every push and pull request, and every Monday | Lint, format, tests and the check of the published results, on Linux and Windows |
| The same | `bench auto duckdb` at 1 million orders. It fails if one generated row or one answer differs. The measurements are kept for 14 days as an artifact |
| The same | CodeQL security analysis of the Python code and the workflows |
| The same | A check of every locked package for known vulnerabilities |
| Every week | Dependabot proposes updates of packages and actions |
| A pushed tag such as `v0.2.0` | All checks again, then a GitHub release with the summary and the charts. The tag must equal the version in `pyproject.toml` |

Cloud runs are not automated on purpose: they cost money and need credentials, and this repository holds neither.

## Development

```bash
uv sync --all-extras
uv run python scripts/check.py          # everything CI checks, side by side
uv run python scripts/check.py --fix    # repair lint and format first
uv run python scripts/check.py --fast   # without the tests
git config core.hooksPath .githooks     # optional: --fast before each commit, everything before each push
```

The tests need no account. They run the adapters against fake drivers, recompute all eight answers in plain Python, and translate all 24 cloud queries to DuckDB to compare their answers. That finds mistakes in the harness and the SQL, but only a real run proves that a platform agrees.

**To add a design:** add a `[variants.<name>]` section to `platforms/<platform>/platform.toml`, and a script beside it if it needs its own tables. A changed query text for one design goes in `queries/<platform>/<name>/`.

## Troubleshooting

| Message | Remedy |
|---|---|
| `... is missing. Run bench generate` | Generate that size first, or use `bench auto` |
| `cannot check the tables ...; run bench load first` | Load that size. The reason in brackets tells if it is something else, such as a missing permission |
| `... is not installed; run uv sync --extra ...` | Install the extra it names |
| `cannot connect: ...` | Sign in with the vendor's own tool, and compare the names in `config/bench.toml`. The rest of the line is the driver's reason |
| `this is not the published data set` | Do not use `--chunks`: another number of files gives other rows |
| `warehouse ... does not have the comment ...` | Name a new warehouse in the config. The benchmark uses only one that it created |
| `the upload folder holds ... Parquet file(s) that this data set does not have` | Delete the files it names, then load again |
| `refusing to connect ... while CI is set` | Your shell sets the variable `CI`. Unset it |
| `cannot resume ...: the session cannot be resumed: ... was ... and is now ...` | Something that affects results has changed. Start a new session |
| The report says `not collected` | Run `bench publish` later. Metering lags by up to a day |

## Limits

One user at a time, one data shape, and compute sizes that are not equal between platforms. Compare before with after on one platform, and use cost to compare platforms. [docs/method.md](docs/method.md#limits) has the full list. Read each vendor's benchmark clause before you publish results.

Next: run the three platforms at 100 million orders. After that: concurrent users, a larger scale and incremental refresh.

## Read more

- [docs/method.md](docs/method.md): rules, cost formulas, dialect differences and limits
- [docs/tuning-log.md](docs/tuning-log.md): each change, with its hypothesis and result
- [docs/audit/report.md](docs/audit/report.md): the engineering audit of this repository, with its open risks
- [docs/writeup.md](docs/writeup.md): the two-page write-up, to be completed from measurements
- `snowflake-scale-and-cost-lab`: my earlier lab, which models Snowflake credits. This one reads live metering.

## Licence

[MIT](LICENSE)
