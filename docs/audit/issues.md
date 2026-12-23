# Audit issues

Six independent reviews produced 42 candidates. Two validators, who had not seen the code before, tried to refute each one and added five
more (N1 to N5). Nobody connected to a cloud platform, so vendor behaviour comes from driver source code and official documentation.

Severity: **P1** wrong published number or uncontrolled spending, **P2** partial failure or important edge case, **P3** minor,
**P4** optional. No P0 was found. "Disclose" means that the behaviour is documented instead of changed, for the reason given.

## Wrong numbers and unplanned spending

| Id | Severity | Issue | Decision |
|---|---|---|---|
| C05 | P1 | `--timeout` is ignored on Databricks and DuckDB | Fix |
| C07 | P1 | `--resume` accepts different hardware or prices, and publishes the result under the old label | Fix |
| N1 | P1 | Fabric metered cost uses 0.538 CU per vCore. With query acceleration the rate is 3.446, so cost could be 6.4 times too low | Fix |
| C03 | P2 | A build that failed halfway is published with a normal-looking cost | Fix |
| C06 | P2 | Cancelling passes the harness's own run id, which no platform knows | Fix |
| C08 | P2 | `--resume` ignores a different query list: extra billable queries, or `ok` while incomplete | Fix |
| C09 | P2 | `--resume` counts errored runs as done and still ends `ok`; run ids can repeat | Fix |
| C10 | P2 | `--resume` measures at once, on a possibly cold warehouse | Fix |
| C11 | P2 | One to six runs still get a "faster" or "slower" verdict | Fix |
| C12 | P2 | A newer session that mostly failed replaces a complete one in the headline | Fix |
| C21 | P2 | An existing Snowflake warehouse is used whatever its size, with or without a credit limit | Fix |
| C27 | P2 | Fabric held cost ignores bursting (1 to 16 times on an F4) | Disclose: metered cost is the figure to use |
| C30 | P2 | Naming a design twice doubles the billable runs | Fix |
| N2 | P2 | Ctrl+C in a DuckDB query is logged as an error, and the session continues | Fix |
| N4 | P2 | A session does not record which query text it ran, so a resume can mix versions | Fix |

## Lost, blocked or misleading results

| Id | Severity | Issue | Decision |
|---|---|---|---|
| C01 | P1 | 20 tests fail when `CI` is set, so CI was red | Fixed in `ac16361` |
| C02 | P2 | `bench teardown fabric` always crashes, and its reminders are never shown | Fix |
| C13 | P2 | One session that has left the platform's history blocks `collect` for all newer ones | Fix |
| C16 | P2 | The README and tuning log say no query changed; the summary flags A2 as faster | Fix |
| C18 | P2 | `bench expected` can replace the published answers with answers for other data | Fix |
| C22 | P2 | Emails, hosts, ids and some token formats survive redaction; plans are not redacted | Fix |
| C24 | P2 | Loading Fabric turns result caching off for every user of the warehouse, without a visible warning | Fix |
| C04 | P3 | The record of a build is lost if the connection drops | Fix |
| C14 | P3 | One session that cannot be drawn blocks every later chart | Fix |
| C15 | P3 | Build cost is almost never complete, because few build statements are metered | Fix: state the coverage |
| C17 | P3 | `method.md` disagrees with the code on mean or median, tolerance and interval coverage | Fix |
| C19 | P3 | A damaged CSV row can be accepted as a correct answer | Fix |
| C36 | P3 | A run can start before Snowflake's search index is ready | Fix |
| C37 | P3 | An interrupt between two DuckDB writes leaves a cell uncollected | Fix |
| N3 | P3 | Two sessions started in the same second overwrite one another's context | Fix |

## Safety, usability and disclosure

| Id | Severity | Issue | Decision |
|---|---|---|---|
| C20 | P3 | Local paths and database names are written to published CSV files | Fix |
| C23 | P3 | Databricks `teardown --all` does not check who owns `bench_files` | Fix |
| C25 | P3 | A token refresh during Fabric `explain` could run the merge for real, on the scratch table | Fix |
| C26 | P3 | Rows are in day order inside each file, so some engines already skip baseline data | Disclose: new data would invalidate the published fingerprints, and the bias understates the gain |
| C28 | P3 | The clustered designs also rewrite files | Disclose |
| C29 | P3 | Checking an empty table crashes instead of reporting it | Fix |
| C31 | P3 | Common mistakes give a traceback | Fix |
| C32 | P3 | `--orders 100500` silently uses the 100,000-order data | Fix |
| C33 | P3 | Files staged from an earlier chunk count are loaded too, and the check fails after paying for the load | Fix |
| C34 | P3 | `--resume` trusts the session name in the file; Databricks literals do not escape backslashes | Fix |
| C35 | P3 | CI actions and the build backend are not pinned | Fix |
| C40 | P3 | Printing report text can crash on Windows when output is redirected | Fix |
| N5 | P3 | `--resume` ignores `--seed` and `--note`, and finds mismatches after billable checks | Fix |
| C38 | P4 | Adding a query would empty the headline | Reject: using the stored list would let a partial session count as complete |
| C39 | P4 | A command in the tuning log lacks `--yes`; the committed chart is out of date | Fix |
| C41 | P4 | `.gitignore` misses temporary and backup files | Fix |
| C42 | P4 | `summary.md` is not written atomically | Fix |
