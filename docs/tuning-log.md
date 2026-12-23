# Tuning log

One change at a time, three hours per platform. Numbers come from [results/summary.md](../results/summary.md), and plans from `results/plans/`. Record changes that did not help too.

## Hours

| Platform | Date | Hours | Work |
|---|---|---:|---|
| Snowflake | | | |
| Databricks | | | |
| Fabric | | | |

## DuckDB (local, 1 million orders)

**Sort orders by `order_ts`.** Hypothesis: A3 reads fewer row groups.

- Plan before: 9 of 9 row groups scanned. Plan after: 1 of 9.
- Time: no measurable change for A3 or six other queries. A2 is flagged as faster (0.56, interval 0.50 to 0.87), which this session cannot confirm: eight unadjusted comparisons give at least one false finding about a third of the time, and other programs were competing for the CPU. Repeat it on an idle machine before believing it.
- Conclusion: the layout works as expected, but this session cannot show whether it saves time.

## Planned, not measured yet

| Platform | Design | Change | Hypothesis | Result |
|---|---|---|---|---|
| Snowflake | `clustered` | Clustering key on the order date | A3 and M1 scan fewer micro-partitions | |
| Snowflake | `search_optimization` | Search optimization (Enterprise edition) | No gain: none of the queries is a point lookup | |
| Databricks | `clustered` | Liquid clustering on `order_ts, customer_id` | A3, W2 and M1 improve | |
| Databricks | `statistics` | `ANALYZE TABLE` on every table | J1 and J2 get a better join plan | |
| Databricks | `broadcast_join`, `shuffle_join` | A join hint | Broadcast wins for products; customer_history may be too large | |
| Fabric | `clustered` | `CLUSTER BY (order_ts)`, in preview | A3 reads less data | |
| Fabric | `lakehouse_vorder` | V-Order, compared with `lakehouse_plain` | A1 to A3 improve | |

Designs outside the default run are named explicitly, together with the design they are compared with:

```bash
uv run bench load databricks --orders 100m --variants statistics --yes
uv run bench run databricks --orders 100m --variants baseline,statistics --yes
```

For the two lakehouse designs, run `platforms/fabric/lakehouse_vorder.py` in a Fabric notebook first.

## Cost of tuning

`bench load` records every build statement, and `summary.md` adds up those that the platform meters and says how many that is. Fabric gives most build statements no label to find them by, so its total covers only a few. Snowflake can also charge for background clustering:

```sql
SELECT table_name, version, SUM(credits_used) AS credits
FROM snowflake.account_usage.automatic_clustering_history
WHERE database_name = 'QUERY_COST_BENCH'
GROUP BY table_name, version;
```
