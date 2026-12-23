# Method

## Data

`bench generate` writes five tables from a fixed seed. Sizes follow the order count.

| Table | Rows at 100m | Notes |
|---|---:|---|
| orders | 100,000,000 | 730 days from 1 January 2024. Because 2024 is a leap year, the window ends on 30 December 2025 (December 2025 has 30 days). The busiest 1% of customers place about 21.5% of orders |
| customers | 5,000,000 | Segment and current city |
| customer_history | about 8,000,000 | One to three address versions per customer, with no gaps or overlaps |
| products | 50,000 | 12 categories |
| orders_delta | 1,000,000 | 80% updates and 20% inserts (0 deletes; about 4.1% of updates are no-ops), all dated in the last 30 days |

Each orders file covers all 730 days, so no whole file can be skipped by date until a platform clusters the table. Rows are in day order inside each file, though, so an engine that skips below file level already skips some baseline data. Gains from clustering are therefore a lower bound on such engines. `results/expected/<size>/manifest.json` holds a fingerprint of every table. `bench generate` fails if your rows differ from it.

> **Manifest reproducibility note:** the v1 schema stores `amount` as `float64` (summation order and platform libm `lognormal`/`exp()` implementations can affect least-significant bits). Candidate items for a future manifest v2 are `decimal128` amounts and null-bitmap fingerprinting.

## Rules

1. Every platform loads the same files, and the totals are checked after loading.
2. Every run's answer is compared with DuckDB's. Counts, keys and dates must be equal. Sums of `amount` may differ by one part in a trillion or half a cent, whichever is larger, because floating-point addition depends on order. The tests also recompute all eight answers in plain Python.
3. The result cache is off, and the platform is asked to confirm it.
4. One warm-up round, then seven measured rounds. Each round runs every query on every design once, in a new random order. The seed is saved.
5. Report the median and the middle half of the runs, never the best run.
6. A comparison needs at least seven measured runs of each design. With fewer, the ratio is shown with "too few runs" and no finding.
7. Three hours of tuning per platform, logged in [tuning-log.md](tuning-log.md).

## Interrupted sessions

Every run is written to disk when it ends, so Ctrl+C or a crash loses at most the statement that was running. `bench run <platform> --resume results/raw/<session>.context.json` continues the session. Options that are left out keep their values.

- **Everything that can change a time or a cost must be the same:** the query text, designs, engine version, compute, prices and their source, seed and timeout. A Snowflake patch release or an edited `price_source` is therefore refused too; start a new session.
- **Caches may be cold again**, so each query that still has measured runs to do gets another warm-up. The summary says how often a session was resumed.
- **A failed run is never repeated.** Trying again until it works would hide timeouts. Its cell shows "failed", and the session ends as `incomplete`.

`--timeout` limits each statement, and is part of the session. A statement that reaches it is a failed run. Three failures in a row stop the session.

The headline shows the newest session at 100 million orders in which every cell can be published. If there is none, it shows the newest complete session with its problems, and names the newer ones that it passed over.

## Time

| Platform | Source | Column |
|---|---|---|
| Snowflake | `ACCOUNT_USAGE.QUERY_HISTORY` | `EXECUTION_TIME` |
| Databricks | Query History API | `execution_time_ms` |
| Fabric | `queryinsights.exec_requests_history` | `total_elapsed_time_ms` |

These are not the same thing. Fabric reports the total elapsed time for the query, while Snowflake and Databricks report execution time without compilation. Compare before with after on one platform, and use cost to compare platforms.

Similarly, *held cost* assumes compute billed strictly while each query executes (mean active time × compute rate × unit price), whereas *metered cost* comes from platform attribution views that exclude idle auto-suspend tails or allocate compute in minimum billing windows.

## Cost

| Measure | Formula |
|---|---|
| Held | mean hours × units per hour × unit price × 1,000 |
| Metered | mean metered units × unit price × 1,000 |

Times are reported as medians, the typical run. Costs use the mean, because a bill adds up every run.

| Platform | Metered units | Known gaps |
|---|---|---|
| Snowflake | `CREDITS_ATTRIBUTED_COMPUTE` plus query acceleration credits | Leaves out idle time and cloud services. Skips queries of about 100 ms or less. A gap between two queries in the same minute is charged to them |
| Databricks | `active_usage_quantity` in `system.billing.attributed_cost`, or the `billing_by_principal` view for workspace admins | Beta. Leaves out idle time. It may be empty on Free Edition, and then only held cost is reported |
| Fabric | `allocated_cpu_time_ms` ÷ 3,600,000 × 0.538 CU per vCore (CU-hours), the [published rate](https://learn.microsoft.com/en-us/fabric/enterprise/fabric-operations) | Valid only while query acceleration is off: with it, [the rate is 3.446](https://learn.microsoft.com/en-us/fabric/enterprise/fabric-operations). So this cost is reported only when the config states `query_acceleration = false` and Fabric reports no accelerated statement; otherwise it is left out, and removed if it was already saved. Compute is allocated in windows of at least a minute, so check the session total against the Capacity Metrics app within 14 days |

**Fabric held cost is not comparable.** It multiplies time by the size of the capacity, but a warehouse can [burst](https://learn.microsoft.com/en-us/fabric/data-warehouse/burstable-capacity) above it (1 to 16 times on an F4) and pay that back later. Use metered cost for Fabric.

Prices are list prices, stored with each session together with their source. On 23 December 2026 the Azure Retail Prices API listed $0.77 per DBU for Premium Serverless SQL and $0.20 per CU-hour for Fabric in Central India. Read the Snowflake credit price for your own edition and region.

## Is a difference real?

`harness/stats.py` resamples the seven rounds 10,000 times and takes the middle 95% of the ratio of medians. Before and after from one round stay together, so a slow period that hits both cancels out. If that interval includes 1, the finding is "no measurable change".

Simulated with seven rounds, no true difference and lognormal noise (4,000 trials), the interval contained the true ratio in about 93.5% of trials instead of 95%, so it is slightly optimistic. Note that with `n = 7` measured runs per side the bootstrap distribution has discrete granularity, and eight unadjusted 95% confidence intervals carry a `1 - 0.95^8 = 33.7%` family-wise false-positive rate under a global null, so treat borderline single-query findings cautiously.

## Differences between dialects

| Query | Difference |
|---|---|
| A1, A2, W1 | Fabric uses `DATETRUNC(MONTH, …)`, the others `DATE_TRUNC('MONTH', …)` |
| A3 | Each platform has its own timestamp literal |
| W2 | Databricks casts both timestamps to dates. Its `DATEDIFF(DAY, …)` counts whole 24-hour periods, while the others count calendar days. Without the cast the answer is wrong |
| M1 | The merge text is the same. The untimed copy before it uses each platform's own clone (on Fabric Warehouse this is a non-atomic 2-statement `DROP` + `CREATE TABLE ... AS CLONE OF`) |

The tests translate all 24 cloud queries to DuckDB and compare the answers. That finds mistakes in the SQL, but only a run on the platform proves the platform agrees.

## Choices that differ from the original plan

- **Snappy instead of Zstandard.** Fabric's `COPY INTO` documents only Snappy and GZIP for Parquet, and every platform must load the same files.
- **M1 matches on `order_id` and `order_ts`.** An order's timestamp never changes, so the result is the same. It gives clustering by date a chance to help the merge.
- **Before and after exist side by side** instead of one after the other, so a slow hour affects both.
- **Databricks uses 2-column liquid clustering (`CLUSTER BY (order_ts, customer_id)`).** Snowflake, Fabric, and DuckDB cluster/sort by `order_ts` alone, whereas Databricks adds `customer_id` to also test skew-heavy sorting/windowing (`W2`) using liquid clustering's multi-column keys.
- **Fabric's metered cost comes from a query**, not from a manual export.

## Limits

- **Compute sizes differ.** An X-Small, a 2X-Small and an F4 are not equal hardware.
- **"Clustered" includes the rewrite.** Building the clustered tables also rewrites their files (`OPTIMIZE ... FULL` on Databricks, `CREATE TABLE AS SELECT` elsewhere), so part of a gain may come from better-sized files.
- **Snowflake generation 2 tunes itself.** [Snowflake Optima](https://docs.snowflake.com/en/user-guide/snowflake-optima) may add hidden indexes and learn better plans between runs. Look for times that fall steadily from round to round.
- **Storage caches stay on.** The results describe a warm warehouse, and both designs compete for the same cache.
- **Databricks may use deletion vectors** in M1, which postpones part of the rewriting cost.
- **One user at a time.** This says nothing about concurrency.
- **Vendor terms.** Read each vendor's benchmark clause before publishing results.
