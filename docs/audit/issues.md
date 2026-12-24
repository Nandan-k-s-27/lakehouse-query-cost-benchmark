# Audit issues

Six independent reviews produced 42 candidates. Two validators, who had not seen the code before, tried to refute each one and added five
more (N1 to N5). Nobody connected to a cloud platform, so vendor behaviour comes from driver source code and official documentation.

Severity: **P1** wrong published number or uncontrolled spending, **P2** partial failure or important edge case, **P3** minor,
**P4** optional. No P0 was found. "Disclose" means that the behaviour is documented instead of changed, for the reason given.

## Wrong numbers and unplanned spending

| Id | Severity | Issue | Decision |
|---|---|---|---|
| C05 | P1 | `--timeout` is ignored on Databricks and DuckDB | Fixed |
| C07 | P1 | `--resume` accepts different hardware or prices, and publishes the result under the old label | Fixed |
| N1 | P1 | Fabric metered cost uses 0.538 CU per vCore. With query acceleration the rate is 3.446, so cost could be 6.4 times too low | Fixed |
| C03 | P2 | A build that failed halfway is published with a normal-looking cost | Fixed |
| C06 | P2 | Cancelling passes the harness's own run id, which no platform knows | Fixed |
| C08 | P2 | `--resume` ignores a different query list: extra billable queries, or `ok` while incomplete | Fixed |
| C09 | P2 | `--resume` counts errored runs as done and still ends `ok`; run ids can repeat | Fixed |
| C10 | P2 | `--resume` measures at once, on a possibly cold warehouse | Fixed |
| C11 | P2 | One to six runs still get a "faster" or "slower" verdict | Fixed |
| C12 | P2 | A newer session that mostly failed replaces a complete one in the headline | Fixed |
| C21 | P2 | An existing Snowflake warehouse is used whatever its size, with or without a credit limit | Fixed |
| C27 | P2 | Fabric held cost ignores bursting (1 to 16 times on an F4) | Disclose: metered cost is the figure to use |
| C30 | P2 | Naming a design twice doubles the billable runs | Fixed |
| N2 | P2 | Ctrl+C in a DuckDB query is logged as an error, and the session continues | Fixed |
| N4 | P2 | A session does not record which query text it ran, so a resume can mix versions | Fixed |

## Lost, blocked or misleading results

| Id | Severity | Issue | Decision |
|---|---|---|---|
| C01 | P1 | 20 tests fail when `CI` is set, so CI was red | Fixed in `ac16361` |
| C02 | P2 | `bench teardown fabric` always crashes, and its reminders are never shown | Fixed |
| C13 | P2 | One session that has left the platform's history blocks `collect` for all newer ones | Fixed |
| C16 | P2 | The README and tuning log say no query changed; the summary flags A2 as faster | Fixed |
| C18 | P2 | `bench expected` can replace the published answers with answers for other data | Fixed |
| C22 | P2 | Emails, hosts, ids and some token formats survive redaction; plans are not redacted | Fixed |
| C24 | P2 | Loading Fabric turns result caching off for every user of the warehouse, without a visible warning | Fixed |
| C04 | P3 | The record of a build is lost if the connection drops | Fixed |
| C14 | P3 | One session that cannot be drawn blocks every later chart | Fixed |
| C15 | P3 | Build cost is almost never complete, because few build statements are metered | Fixed: the coverage is stated |
| C17 | P3 | `method.md` disagrees with the code on mean or median, tolerance and interval coverage | Fixed |
| C19 | P3 | A damaged CSV row can be accepted as a correct answer | Fixed |
| C36 | P3 | A run can start before Snowflake's search index is ready | Fixed |
| C37 | P3 | An interrupt between two DuckDB writes leaves a cell uncollected | Fixed |
| N3 | P3 | Two sessions started in the same second overwrite one another's context | Fixed |

## Safety, usability and disclosure

| Id | Severity | Issue | Decision |
|---|---|---|---|
| C20 | P3 | Local paths and database names are written to published CSV files | Fixed |
| C23 | P3 | Databricks `teardown --all` does not check who owns `bench_files` | Fixed |
| C25 | P3 | A token refresh during Fabric `explain` could run the merge for real, on the scratch table | Fixed |
| C26 | P3 | Rows are in day order inside each file, so some engines already skip baseline data | Disclose: new data would invalidate the published fingerprints, and the bias understates the gain |
| C28 | P3 | The clustered designs also rewrite files | Disclose |
| C29 | P3 | Checking an empty table crashes instead of reporting it | Fixed |
| C31 | P3 | Common mistakes give a traceback | Fixed |
| C32 | P3 | `--orders 100500` silently uses the 100,000-order data | Fixed |
| C33 | P3 | Files staged from an earlier chunk count are loaded too, and the check fails after paying for the load | Fixed |
| C34 | P3 | `--resume` trusts the session name in the file; Databricks literals do not escape backslashes | Fixed |
| C35 | P3 | CI actions and the build backend are not pinned | Fixed |
| C40 | P3 | Printing report text can crash on Windows when output is redirected | Fixed |
| N5 | P3 | `--resume` ignores `--seed` and `--note`, and finds mismatches after billable checks | Fixed |
| C38 | P4 | Adding a query would empty the headline | Reject: using the stored list would let a partial session count as complete |
| C39 | P4 | A command in the tuning log lacks `--yes`; the committed chart is out of date | Fixed |
| C41 | P4 | `.gitignore` misses temporary and backup files | Fixed |
| C42 | P4 | `summary.md` is not written atomically | Fixed |

## Independent audit of the fixes

Two auditors who had written none of the fixes tried to break each one and reverted the important fixes one by one, to see that a test
notices. They approved all but two:

| Id | Why it was rejected | Correction |
|---|---|---|
| N1 | A wrong Fabric cost that was already saved survived a later `collect` that knew better | `collect` removes saved costs when the adapter rejects the metering |
| C31 | Missing connection keys, tables that are not loaded and missing extras still gave a traceback | Each is one line that names the remedy |

They also found these new problems, all fixed with a regression test:

| Severity | Issue |
|---|---|
| P2 | The thread that makes a statement interruptible added its own scheduling delay to measured times (20 ms in the middle case on a busy laptop). No published number was taken with that code |
| P3 | Signatures in storage URLs and JSON web tokens were not masked |
| P3 | Ctrl+C in the instant a statement starts did not cancel it |
| P4 | A quoted secret that was cut off after a backslash was not masked |
| P4 | The headline note called a session with a wrong answer "incomplete or uncollected" |
| P4 | `--resume` without `--orders` was refused for every size except 1m |
| P4 | `--orders 100500` still meant 100k for `teardown` and `plans` |
| P4 | `bench run` ended with an error although a repeated warm-up had made the session `ok` |

## Final audit

A third auditor reviewed these corrections, the automation and the refactoring. All corrections except two were approved: C31 still gave
a traceback when a platform could not be reached, and an interrupt in the first instant of a thread's life was still lost. In 2,079
comparisons of old and new code, the refactoring changed one behaviour. All of the following are now fixed with a test:

| Severity | Issue |
|---|---|
| P2 | `bench auto` could upload and load before it noticed a wrong `--runs` or data that is not the published set |
| P3 | `bench publish` stopped when one platform could not be reached, and wrote no summary |
| P3 | C31: a missing driver or a failed sign-in gave a traceback |
| P4 | A metrics row that was cut short was accepted after the refactoring. It is refused again |
| P4 | An interrupt before the statement's thread had really started did not stop it |
| P4 | A rejected Fabric cost could return after the proof had left Fabric's history |
| P4 | A signature in JSON was not masked |

These last seven corrections have regression tests, but no independent auditor has reviewed them.
