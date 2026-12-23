# Same eight queries, three platforms: a reproducible cost and performance benchmark

What do eight analytical queries over 100 million skewed orders cost on Snowflake, Databricks and Microsoft Fabric, before and after physical tuning? This repository generates the data, runs the queries, checks every answer and reads the cost from each platform's own metering.

It does not rank vendors, and it is not a TPC benchmark.

> **Status, 23 December 2026: the cloud platforms have not been measured yet.** The generator, queries, harness and report work end to end on DuckDB. The Snowflake, Databricks and Fabric adapters are tested against fake drivers only and have not connected to a real account. [results/summary.md](results/summary.md) shows a dash wherever no measurement exists.

## Architecture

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
  M --> R["results/summary.md"]
```

Each physical design lives in its own schema (`baseline_100m`, `clustered_100m`), so the SQL is the same before and after, and both run in the same shuffled rounds.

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

## Try it locally

You need [uv](https://docs.astral.sh/uv/). This uses 1 million orders and no cloud account.

```bash
uv sync                                   # add --extra charts for charts, or --all-extras for cloud adapters
uv run bench generate --orders 1m         # also checks the rows against the published fingerprints
uv run bench load duckdb --orders 1m --out build
uv run bench run duckdb --orders 1m --out build
```

## Run a platform

**Once:** copy `config/bench.example.toml` to `config/bench.toml` and fill in the platform's section, including the unit price you read that day. Sign-in uses each vendor's own profile, so no secret goes in this repository.

| Platform | Needs |
|---|---|
| Snowflake | A named connection in `~/.snowflake/connections.toml`, using `ACCOUNTADMIN` for initial setup (required to create a resource monitor), or `--skip-setup` after an admin runs `platforms/snowflake/setup.sql` |
| Databricks | A profile in `~/.databrickscfg` and one SQL warehouse |
| Fabric | A warehouse and a lakehouse in one workspace, `az login`, and ODBC Driver 18 for SQL Server |

**Prepare the data.** The full size needs about 10 GB of disk, and several GB of free memory for the expected answers.

```bash
uv run bench generate --orders 100m
uv run bench load duckdb --orders 100m --variants baseline --out build
uv run bench expected --orders 100m
```

**Then three commands per platform.** Do a pass with `--orders 1m --out build` first, because it costs very little.

```bash
uv run bench load snowflake --orders 100m --yes   # upload, create, check totals, build the tuned design
uv run bench run snowflake --orders 100m --yes    # 128 runs; --yes confirms that they are billable
uv run bench collect snowflake                    # the next day, because metering lags
```

Finish with `uv run bench report`, `uv run bench chart` and `uv run bench plans snowflake --orders 100m --yes`. `uv run bench teardown snowflake --orders 100m` prints the scale-scoped teardown offline and runs it only with `--yes`; add `--all` to also remove cross-scale objects (database, warehouse, resource monitor, or Databricks `bench_files`).

## What stops a wrong number from being published

- A result appears only if all seven measured runs are present, returned the right answer, missed the result cache and have a server-side time. Otherwise the table shows the reason.
- The harness asks the platform whether its result cache is off, and refuses to run if it is on.
- Loaded tables must match the generator's row counts, key sums, quantities and timestamp range.
- A change is called faster or slower only if the 95% bootstrap interval of the ratio excludes 1.
- CI rebuilds `summary.md` from the raw files and fails if the committed copy differs.
- The runner refuses to start a cloud session in CI.

## What I measured so far

Only a local DuckDB session at 1 million orders. Sorting orders by date cut A3's scan from 9 of 9 row groups to 1 of 9 ([before](results/plans/duckdb/1m/baseline/A3.txt), [after](results/plans/duckdb/1m/clustered/A3.txt)). That is a change in work, not in time. Seven of the eight queries showed no measurable change in time. The summary flags A2 as faster, but that is not evidence of a gain: the queries take a fraction of a second at this size, the laptop was busy, and eight unadjusted comparisons produce at least one false finding about a third of the time.

## What I would change next

Run the three platforms at 100 million orders. After that: concurrent users, a larger scale and incremental refresh.

## Read more

- [docs/method.md](docs/method.md): rules, cost formulas, dialect differences and limits
- [docs/tuning-log.md](docs/tuning-log.md): each change, with its hypothesis and result
- [docs/writeup.md](docs/writeup.md): the two-page write-up, to be completed from measurements
- `snowflake-scale-and-cost-lab`: my earlier lab, which models Snowflake credits. This one reads live metering.
