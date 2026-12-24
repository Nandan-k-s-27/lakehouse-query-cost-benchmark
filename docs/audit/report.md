# Engineering audit report

24 December 2026. The full list of issues is in [issues.md](issues.md).

## Executive summary

**Verdict: APPROVED WITH RISKS.** The local DuckDB path is verified end to end. The three cloud adapters are verified only against fake drivers, the vendors' driver source and their documentation: nobody connected to a real account. Treat the first load on each platform as a test, at 1 million orders.

| Area | State |
|---|---|
| Codebase health | Good. The longest module was split, and duplicate and unreachable code was removed |
| Architecture | Sound and unchanged: generator, adapters, raw files, derived report. No published number is typed by hand |
| Correctness of results | The weakest area at the start: 15 issues could lead to a wrong number or unplanned spending. All are fixed or disclosed |
| Security | No secret was found in the repository. Error texts and plans are masked before they are written. Workflows are pinned to commits and hold minimal rights |
| Performance | No problem found at 1 million orders. 100 million was not run |
| Testing | 236 tests became 451, and coverage with branches rose from 85% to 93% |

## Issue summary

| | P0 | P1 | P2 | P3 | P4 | Total |
|---|---:|---:|---:|---:|---:|---:|
| Validated in the first review | 0 | 4 | 18 | 21 | 4 | 47 |
| Fixed | 0 | 4 | 17 | 19 | 3 | 43 |
| Disclosed instead of changed | 0 | 0 | 1 | 2 | 0 | 3 |
| Rejected | 0 | 0 | 0 | 0 | 1 | 1 |
| Found later by the auditors, all fixed | 0 | 0 | 2 | 3 | 9 | 14 |

"Fixed" means that the cause is removed, a regression test exists and passes, and an auditor who did not write the fix approved it. Two kinds of exception: C16, C17, C35, C39 and C41 change documents or settings, which no unit test covers, and the last seven corrections, C31 among them, were made after the final audit and have tests but no independent approval.

## P1 and P2 issues

| Id | Cause and effect | Fix | Regression test |
|---|---|---|---|
| C01 P1 | Tests inherited the variable `CI`, which makes the harness refuse cloud commands: 20 failures on GitHub only | `tests/conftest.py` unsets it for every test | The suite itself, run in CI |
| C05 P1 | Databricks and DuckDB ignored `--timeout`, so a runaway query had no limit | A session setting on Databricks and a timer on DuckDB, both outside the measured time | `test_databricks_timeout_*`, `test_duckdb_timeout_*` |
| C07 P1 | `--resume` compared too little, so runs from other hardware or prices were published under the old label | `resume.py` compares everything that can change a time or a cost, before connecting where possible | `test_resume_refuses_anything_that_is_not_the_same`, `test_changed_hardware_*`, `test_a_changed_price_*` |
| N1 P1 | Fabric bills 6.4 times more per vCore with query acceleration, which the cost formula ignored | Cost is reported only when acceleration is known to be off, and a saved cost is removed when it is not | `test_fabric_reports_a_cost_only_*`, `test_a_saved_fabric_cost_*` |
| C02 | `teardown fabric` needed values that only exist after an upload, and always crashed | The script needs only the size; reminders come from the adapter | `test_fabric_teardown_*` |
| C03 | A build was recorded only at its end, so half a build looked finished | The context says "running" first, and every statement gets a row | `test_an_unfinished_build_never_shows_a_cost` |
| C06, N2 | Cancelling used an id that no platform knows, and DuckDB dropped interrupts | Each adapter stops its own statement on an interrupt | `test_*interrupt*` |
| C08 to C10 | A resumed session accepted another query list, counted failures as done and measured on a cold warehouse | Stored options win, failures are final, status `incomplete`, and a new warm-up | `test_resume_*`, `test_failed_runs_are_final_*` |
| C11 | A verdict was printed for any number of runs | Seven runs of each design are required | `test_too_few_runs_*` |
| C12 | The newest session was always the headline, even when most of it had failed | A fully published session is preferred, and the skipped ones are named | `test_headline_*` |
| C13 | One failing session ended `collect` for all | The others continue, and the command fails at the end | `test_collect_goes_on_*` |
| C16 | The text disagreed with the generated summary | Corrected by hand | None: prose |
| C18 | `expected` did not check whose data it read | It refuses data without the published fingerprints | `test_expected_answers_need_the_published_data` |
| C21 | Any warehouse with the configured name was used | It must carry the benchmark's comment and be X-Small | `test_snowflake_preflight_*` |
| C22 | Masking missed emails, hosts, ids and several token formats, and plans were not masked | Wider patterns, plus each adapter's private values | `test_redact_*`, `test_plans_are_redacted_*` |
| C24 | Loading Fabric changed a setting for every user without saying so | A visible warning, and a reminder to undo it | `test_fabric_warnings_and_reminders` |
| C27 | Held cost ignores Fabric's bursting | Disclosed: metered cost is the figure to use | None |
| C30 | A design named twice ran twice | Duplicates are removed | `test_a_design_named_twice_*` |
| N4 | A session did not record which SQL it ran | A hash of the text is stored and compared | `test_queries_hash_*` |

The P3 and P4 issues are in [issues.md](issues.md).

## How the fixes were verified

- Two auditors reviewed the fixes without having written any. They reverted 53 fixes or parts of fixes one at a time. A related test failed in every case but one, where it hung instead.
- They stopped 12 real DuckDB sessions 55 times at random moments, 10 of them with a hard kill. All 12 resumed to exactly the planned 48 measured runs.
- They rejected two fixes, N1 and C31, and found eight new problems. All ten were corrected.
- A third auditor reviewed those corrections, the automation and the refactoring. Reverting a correction made a test fail in all 16 trials, and 2,079 comparisons of old and new code found one difference. This auditor reported seven more points, one of them P2. All were corrected.

## Code changes

- **New modules:** `harness/records.py`, `resume.py`, `collect.py` and `loading.py`, split from `runner.py` and `cli.py`.
- **New commands:** `bench auto` and `bench publish`. Existing commands and file formats still work; old sessions report identically.
- **Stricter behaviour:** resuming, order counts that are not whole thousands, a missing connection key, a warehouse the benchmark did not create, and leftover files in the upload folder are now refused with a message.
- **Automation:** `scripts/check.py`, optional Git hooks, CI on Linux and Windows with a weekly run, CodeQL, a vulnerability check of all packages, Dependabot and releases from tags.
- **Dependencies:** `pytest-xdist` was added for development, to run the tests in parallel. No runtime dependency was added or removed. The build backend and all actions are pinned.
- **Licence:** the repository's initial Apache licence file was replaced with MIT, which the project already declared.

## Test results

| | Before | After |
|---|---:|---:|
| Tests passed | 236 (216 with `CI` set) | 451 |
| Failed | 0 (20 with `CI` set) | 0 |
| Skipped | 0 | 0 |
| Coverage, lines and branches | 85% | 93% |
| Ruff lint and format | clean | clean |

The pipeline at 1 million orders also ran for real: on this Windows laptop, with a crash and a resume, and on GitHub's Linux machines. There the rows and all answers equal the published ones.

## Remaining risks

**Not tested**

- Any real cloud platform: sign-in, upload, SQL, metering columns and error texts. Check these first on the first load:
  - Snowflake: `SHOW WAREHOUSES` should give the resource monitor's name. If it gives an id, a changed `credit_quota` is skipped with a message.
  - Databricks: whether an interrupt right after a statement starts is cancelled on the server.
  - Fabric: whether query acceleration is off in your workspace.
- Anything at 100 million orders, including memory use and duration.
- The release workflow, because no tag has been pushed.

**Known and accepted**

- `pillow` 13.0.0, which matplotlib needs, has a known vulnerability without a fix (CVE-2026-137940). It needs a crafted image and a function that this project never uses, so the check ignores this one entry. Remove the exception when a fixed version is out.
- C26: rows are in day order inside each file, so gains from clustering are a lower bound on some engines. Changing this would invalidate the published fingerprints.
- C27: Fabric's held cost is not comparable. C28: "clustered" includes the effect of rewriting files.
- With seven runs, the interval holds the true ratio in about 93.5% of cases instead of 95%, and eight comparisons are not adjusted.
- A wheel built from this project omits `queries/` and `platforms/`, so run it from a clone. Nothing is published to PyPI.

**Next steps**

1. Run `bench auto <platform> --orders 1m --out build --yes` on each platform, and compare the metered cost with the vendor's own page.
2. Fix what that shows, then measure at 100 million orders.
3. Repeat the DuckDB session on an idle machine.
