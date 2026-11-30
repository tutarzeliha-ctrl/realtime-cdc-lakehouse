# Verification Record

Environment: Windows, PowerShell, Docker Desktop, Python 3.12.0, `kafka-python-ng 2.2.3`, `duckdb 0.10.0`.
Services: `postgres:16`, `confluentinc/cp-kafka:7.6.1`, `confluentinc/cp-zookeeper:7.6.1`, `debezium/connect:2.4`.
Date: 2026-11-23.

The outputs below were copied from terminal screenshots taken during the run.

## 1. Unit and failure-scenario tests

```text
pytest -v
collected 13 items
...
13 passed in 0.89s
```

The three regression tests added in this release failed against the previous code and pass now:

- `test_restart_refreshes_stale_parquet_after_export_failure`
- `test_precise_decimal_strings_are_always_base64[1234-expected0]`
- `test_precise_decimal_strings_are_always_base64[NAN0-expected1]`

Kafka is replaced by a mock at the test boundary; DuckDB and Parquet files are real (pytest `tmp_path`).

## 2. Schema mismatch found and recovered

Starting the consumer against an existing `lakehouse.duckdb` from an older consumer version produced a retry loop:

```text
[ERROR] Consumer crashed, retrying in 3s: Binder Error: Referenced column "updated_at" not found in FROM clause!
```

Check:

```text
DESCRIBE orders  ->  order_id, customer_name, amount, status, created_at, source_ts_ms, connector_ts_ms
```

The old table had no `updated_at` or `is_deleted` column. Recovery used the rebuild procedure from the README (old file renamed, consumer group rewound to earliest). After restart:

```text
Committed Kafka offset dbserver1.public.orders[0]->1 (last_applied_offset=0) and refreshed Parquet snapshot.
...
Committed Kafka offset dbserver1.public.orders[0]->7 (last_applied_offset=6) and refreshed Parquet snapshot.
```

All 7 historical events in the topic were applied to the new DuckDB file.

## 3. INSERT → UPDATE → DELETE

```text
INSERT INTO public.orders ... VALUES (201, 'Live Test', 150.250, 'CREATED');   -> INSERT 0 1
UPDATE public.orders SET amount = 210.750, status = 'PAID' WHERE order_id = 201; -> UPDATE 1
DELETE FROM public.orders WHERE order_id = 201;                                -> DELETE 1
```

State after stopping the consumer:

```text
orders : [(1, Decimal('25.500'), 'CREATED', False), (101, Decimal('210.750'), 'DELETED', True), (201, Decimal('210.750'), 'DELETED', True)]
offsets: [('dbserver1.public.orders', 0, 9)]
parquet: [(1, Decimal('25.500'), 'CREATED', False), (101, Decimal('210.750'), 'DELETED', True), (201, Decimal('210.750'), 'DELETED', True)]
```

- Order 201 keeps its last amount as an exact decimal and is soft-deleted.
- Orders 1 (seed row) and 101 (an earlier test) were rebuilt from Kafka history.
- The Parquet snapshot matches DuckDB.

## 4. Restart without new messages

The consumer joined the group and was assigned `dbserver1.public.orders` partition 0. No `Committed Kafka offset` lines appeared: there were no messages after the committed offset.

## 5. Forced replay

With the consumer stopped, the consumer group was rewound to offset 0, so Kafka redelivered all 10 messages:

```text
NEW-OFFSET 0
...
Skipping already applied offset topic=dbserver1.public.orders partition=0 offset=0 (last_applied=9)
...
Skipping already applied offset topic=dbserver1.public.orders partition=0 offset=9 (last_applied=9)
```

State after stopping the consumer was identical to section 3 (same three rows, `last_applied_offset = 9`, Parquet equal to DuckDB).

## 6. Clean install from GitHub

The repository was cloned into a new folder (`cdc-clean-test`), so Docker Compose created new containers and empty volumes. Only the README steps were used:

```text
git clone https://github.com/tutarzeliha-ctrl/realtime-cdc-lakehouse.git cdc-clean-test
python -m venv venv; .\venv\Scripts\Activate.ps1
pip install -r requirements.txt     -> kafka-python-ng 2.2.3, duckdb 0.10.0, pyarrow 15.0.0, pytest 8.0.0
pytest -v                           -> 13 passed in 1.24s
docker compose up -d
(connector registered with curl.exe as in the README)
python .\lakehouse_consumer.py
Successfully joined group lakehouse-cdc-consumer-v1 with generation 1
Committed Kafka offset dbserver1.public.orders[0]->1 (last_applied_offset=0) and refreshed Parquet snapshot.
```

The seed row from `init.sql` reached DuckDB through Debezium's initial snapshot.

## 7. Analytics layer (dbt)

Run on Windows from `analytics/`, in its own virtual environment (`dbt-core 1.12.7`, `dbt-duckdb 1.11.1`, `duckdb 2.0.1`).

```text
dbt build --vars "{orders_snapshot_path: sample_data/orders_snapshot_sample.parquet}"
Done. PASS=13 WARN=0 ERROR=0 SKIP=0     (milestone 1: stg_orders, fct_orders)

dbt build                               (live orders_snapshot.parquet)
Done. PASS=13 WARN=0 ERROR=0 SKIP=0     (milestone 1)
Done. PASS=20 WARN=0 ERROR=0 SKIP=0     (milestone 2: + snapshot and fct_order_status_daily)
```

Current state from `fct_orders` on the live data: 4 cancelled, 1 pending, 1 successful. These are the test orders created during the verification runs above, not customer data. On 23 and 24 November, `fct_order_status_daily` shows the same counts, which is what `assert_daily_status_matches_current_state` checks.

Checked in a separate environment before the Windows run:

- Three simulated daily runs (20, 21, 22 November) give the expected end-of-day status for each order.
- Running `dbt build` twice with unchanged data adds no rows to the snapshot history.
- An unmapped source status (`SHIPPED`) raises a warning in staging and fails the `fct_orders` build.
- Changing a history row by hand makes `assert_daily_status_matches_current_state` fail.

## 8. Orchestration (Airflow)

Airflow 3.4.0 in Docker on Windows (`docker compose up -d --build airflow`), consumer on the host.

**Tests:** `pytest orchestration/tests` passes in the Airflow environment (23 passed); in the consumer venv the DAG structure test is skipped (no Airflow).

**Quiet period (no new orders, snapshot several hours old):** `cdc_freshness_check` ran every 5 minutes and stayed green: lag 0 means up to date, however old the snapshot is.

**First `daily_analytics` runs failed in `dbt_build`:**

```text
KeyError: 'dbt_duckdb://macros/adapters.sql'      (dbt exit code 2: dbt could not start)
```

Cause: `analytics/target/partial_parse.msgpack` had been written by dbt on Windows; the Linux container shares the folder and reused it. Fix: the container runs `dbt build --target-path /opt/airflow/dbt/target --log-path /opt/airflow/dbt/logs --no-partial-parse`. The next run passed:

```text
freshness_gate   success
dbt_build        success   (11.1 s)
reconcile_source_with_snapshot   success
PostgreSQL and snapshot agree: 2 orders, total 175.000.
```

The two live orders are 1 (25.500) and 204 (149.500); deleted orders are excluded on both sides.

**Stopped consumer:**

1. Consumer stopped; order 301 inserted (`INSERT 0 1`).
2. `cdc_freshness_check` stayed **green**. Diagnosis: `docker compose ps` did not list `connect`, the connector status endpoint did not respond, and the consumer group showed `LOG-END-OFFSET 25, LAG 0`. The change had never reached Kafka. The `connect` container had stopped, most likely when Kafka was recreated while Airflow was being added (not confirmed).
3. `docker compose up -d connect` → connector and task `RUNNING`; Debezium read order 301 from the replication slot (`LAG 1`).
4. `cdc_freshness_check` at 23:33 and 23:35: **failed**, alert logged.
5. Consumer started: `Committed Kafka offset dbserver1.public.orders[0]->26 (last_applied_offset=25)` at 23:37.
6. `cdc_freshness_check` at 23:38: **success**, without any manual reset.

**Connector check added after step 2.** Checked in a test environment with Airflow 3.4.0: with Connect unreachable, `consumer_is_up_to_date` succeeds and `debezium_connector_is_running` fails; with the connector running, both succeed.

**Connector check, live:** `docker compose stop connect` → `cdc_freshness_check` at 23:54: `consumer_is_up_to_date` success, `debezium_connector_is_running` **failed**. `docker compose start connect` → run at 23:55: both **success**.

## 9. Clean install of v1.2 from GitHub

Date: 2026-11-25. The repository was cloned into `C:\cdc-clean-v12`, outside OneDrive, while the original project's containers were stopped. Docker Compose created new containers and empty volumes. Image layers were reused from the local Docker cache, so this does not test a first-time image download. Only the README steps were used.

```text
git clone https://github.com/tutarzeliha-ctrl/realtime-cdc-lakehouse.git cdc-clean-v12
python -m venv venv; .\venv\Scripts\Activate.ps1; pip install -r requirements.txt
docker compose up -d                 -> zookeeper, postgres, kafka healthy; connect, airflow started
(connector registered)               -> connector RUNNING, "tasks":[] at first;
                                        a few seconds later task 0 RUNNING
pytest -v                            -> 32 passed, 1 skipped (Airflow DAG test: Airflow not installed in this venv)
INSERT / UPDATE / DELETE order 201   -> INSERT 0 1, UPDATE 1, DELETE 1 (consumer not yet running)
python .\lakehouse_consumer.py       -> joined group, caught up on the waiting messages
orders : [(1, 25.500, 'CREATED', False), (201, 210.750, 'DELETED', True)]
offsets: [('dbserver1.public.orders', 0, 3)]
parquet: same rows as DuckDB
```

The changes were made while the consumer was stopped; it applied all four messages (seed row, insert, update, delete) once each after starting.

**dbt, first attempt (failed):** the README ran the sample data and then the live data against the same `analytics.duckdb`.

```text
dbt build --vars "{orders_snapshot_path: sample_data/...}"   -> PASS=20 ERROR=0
dbt build                                                     -> PASS=19 ERROR=1
assert_daily_status_matches_current_state: 5 rows -> orders 101, 204, 206, 207, 208, current status None
```

Cause: the snapshot kept the sample orders as open versions; they do not exist in the live data. The test caught the mismatch. Fix: a separate `sample` target in `profiles.yml` writing to `analytics_sample.duckdb`, and the README now uses `dbt build --target sample` for the sample data. The contaminated file was renamed, not deleted.

**dbt, after the fix:**

```text
dbt build --target sample --vars "{orders_snapshot_path: sample_data/...}"   -> PASS=20 ERROR=0
dbt build                                                                    -> PASS=20 ERROR=0
```

**Airflow:** both DAGs switched on in the UI.

- `cdc_freshness_check`: 3 runs, all success (consumer stopped, no unprocessed messages).
- `daily_analytics`: scheduled run (06:00 UTC, started when the DAG was switched on) and a manual run; in both, `connector_gate`, `freshness_gate`, `dbt_build` and `reconcile_source_with_snapshot` succeeded.
- Reconciliation log: `PostgreSQL and snapshot agree: 1 orders, total 25.500.` (order 201 is deleted and excluded on both sides).

**README changes from this run:** wait note after connector registration; reminder to activate `venv` in every new terminal; separate dbt target for sample data.

## 10. Continuous integration (v1.3)

Date: 2026-11-26. Workflow `.github/workflows/ci.yml` on GitHub Actions (Ubuntu, Python 3.12), two jobs: `pytest` and `dbt build` on the sample data.

| Run | Commit | Change | Consumer tests | dbt build |
|---|---|---|---|---|
| CI #1 | `87a3788` | Workflow added | success | success |
| CI #2 | `6727214` | One expected value changed on purpose (`-2658.824` → `-2658.825`) | **failed**: 1 failed, 31 passed, 1 skipped | success |
| CI #3 | `c6d8201` | `git revert` of CI #2 | success | success |

CI #2 reported the exact assertion: `assert Decimal('-2658.824') == Decimal('-2658.825')`. The check can fail, and a failure in one job does not hide the result of the other.

Before the first push, both commands were also run in a separate Linux environment with Python 3.12 (32 passed, 1 skipped; dbt PASS=20). With Python 3.13, `pyarrow 15.0.0` could not be installed, so CI is pinned to 3.12.

## 11. Dead-letter handling (v1.4)

Date: 2026-11-28. Clean install folder `C:\cdc-clean-v12`, Windows, Python 3.12, Airflow in Docker.

**Tests.** Before the code was written, the new tests failed for the right reason (`ValueError: Failed to decode precise decimal value='not-base64!'`: the consumer stopped on the bad message). After the change: 42 passed, 1 skipped, locally and in GitHub Actions (CI #5, CI #6). A guard test checks that a system error (simulated `duckdb.IOException`) is not dead-lettered; widening the rule to `except Exception` turned that test red, and the change was reverted.

The existing test `test_transaction_rollback_on_mutation_failure_skips_commit` described the old behaviour (stop on a bad message). It was rewritten as `test_poison_message_is_rolled_back_then_dead_lettered`; the "no commit on failure" guarantee stays covered by the system-error tests.

**Live: bad message between two valid orders.** Order 301 inserted in PostgreSQL, a message with `"amount":"not-base64!"` written directly to the Kafka topic (Debezium does not produce such values), then order 302 inserted. Consumer log:

```text
15:39:08  Committed Kafka offset ...[0]->5 (last_applied_offset=4)
15:39:27  [WARNING] Dead-lettered message ... offset=5: ValueError: Failed to decode precise decimal value='not-base64!', scale=3
15:39:27  Committed Kafka offset ...[0]->6 (last_applied_offset=5)
15:39:44  Committed Kafka offset ...[0]->7 (last_applied_offset=6)
```

State after stopping the consumer:

```text
orders : 301, 302 (no row for 9001)
dead   : (5, 9001, 'ValueError', '2026-11-28T12:39:27Z', '{"payload":{"op":"c","after":{"order_id":9001,...')
offsets: 6
parquet: 301, 302
```

**Live: replay.** Consumer stopped, group reset to the earliest offset, consumer started: offsets 0–6 were skipped as already applied, including the dead-lettered offset 5. Afterwards: 1 dead-letter row, 4 orders (unchanged).

**Live: Airflow alert.** A second bad message (order 9002, offset 7) was written; it was dead-lettered at 15:52:35 (`2026-11-28T12:52:35Z`), so it left the 15-minute window at 16:07:35. `no_new_dead_letters`:

```text
15:53  red    "2 message(s) dead-lettered in the last 15 min (2 in total)"
15:55  red    attempt 1 at 15:55:01: "1 message(s) dead-lettered in the last 15 min (2 in total)"
16:00  red
16:05  red    "1 message(s) dead-lettered in the last 15 min (2 in total)"
16:10  green  both rows older than 15 minutes
```

The run list later showed 15:55 as green. The task history explains why: the task had been cleared and re-run by hand twice (retries are off for this DAG). Attempt 2 at 15:56:20 was red with the same message; attempt 3 at 16:14:34 was green ("No new dead letters (2 older in total)"), which is correct for that time. Airflow's run list shows only the latest attempt; earlier attempts and their logs are kept under the task's tries. The first version of this section said "15:55 red" before that log had been read; it was corrected after checking all three attempts.

The consumer and connector checks stayed green throughout.

## 12. Replication slot monitoring (v1.5)

Date: 2026-11-30. Clean install folder `C:\cdc-clean-v12`, Windows, Airflow in Docker. Times are Türkiye time (UTC+3).

**Tests.** Six new tests describe the rule (missing slot, inactive slot with little WAL, over the limit, exactly at the limit, active but over the limit, lost WAL). They failed before the code existed and pass now: 48 passed, 1 skipped, in a separate Linux environment and on Windows. Changing `>` to `>=` turned the boundary test red; the change was reverted.

**Before the code: a stopped Debezium on an idle database.** After a reboot, Kafka exited with `NodeExistsException` (its old ZooKeeper registration was still there) and started on a second `docker compose up -d`. While Connect was down, the slot was `active = f` with 1840 bytes retained: inactive, but no disk risk. This is why the rule uses bytes, not inactive time.

**Live: green.** The new task ran against the real database (DAG version v3):

```text
21:05:02  Replication slot 'orders_cdc_slot' (active) retains 0.0 MB of WAL (limit 1024 MB).
          Returned value: {'active': True, 'retained_bytes': 736}
```

**Live: red.** The limit was lowered to 5 MB for the test (`SLOT_WAL_ALERT_MB=5` in `.env`; `printenv` in the container returned `5`). Connect was stopped, and 100,000 rows were written to a scratch table, `wal_load_test`. The connector captures only `public.orders`, so nothing reached Kafka or the consumer.

```text
22:26:26  replication_slot_wal_is_bounded   failed
          Replication slot 'orders_cdc_slot' (inactive) retains 15.6 MB of WAL (limit 5 MB).
          debezium_connector_is_running     failed
          consumer_is_up_to_date, no_new_dead_letters   success
```

Between two psql readings the slot grew from 15 MB to 16 MB with no new writes from us. `pg_stat_user_tables` showed autovacuum and autoanalyze on `wal_load_test` at 22:26:23. PostgreSQL writes WAL for its own maintenance; how much of the change came from autovacuum and how much from `pg_size_pretty` rounding was not measured.

**Live: starting Connect was not enough.** After `docker compose start connect`, the slot was `active = t` but still kept 16 MB, and the 22:32 and 22:38 runs stayed red (connector check green).

| Time | Action | `retained` | not confirmed by Debezium |
|---|---|---|---|
| about 22:35 | order 501 inserted; consumer committed offset 9 at 22:35:26 | 16 MB | 127 kB (at 22:39) |
| 22:44 | no open transactions apart from the query itself | 16 MB | — |
| about 22:45 | `CHECKPOINT`, order 502 | 16 MB | 1488 bytes (at 22:47) |
| 22:49 | raw values | 16,312,512 bytes | `restart_lsn 0/198C650`, `confirmed_flush_lsn 0/291A940` |
| about 22:50 | `CHECKPOINT`, order 503 | **2,736 bytes** (at 22:52) | `restart_lsn 0/291A978`, `confirmed_flush_lsn 0/291AED8` |

```text
22:52:39  all four tasks of cdc_freshness_check: success
```

Reading: Debezium confirmed each change on `orders` quickly, but PostgreSQL moved `restart_lsn` (the oldest WAL it must keep) only later: the new `restart_lsn` (`0/291A978`) is right after the position Debezium had confirmed one round earlier (`0/291A940`). The traffic had gone to a table Debezium does not capture, so without new changes on `orders` there was nothing to confirm and the WAL stayed on disk. This matches the case described in Debezium's PostgreSQL documentation ("WAL disk space consumption"), where heartbeats are the suggested fix. Heartbeats are not configured in v1.5.

Afterwards the limit was restored (`printenv` returned `1024`). Test orders 501, 502 and 503 remain in `orders`.

Not verified: why `restart_lsn` was at `0/198C650` (it may be the start of the 100,000-row transaction; not measured); the missing-slot and lost-WAL cases live; the behaviour with heartbeats.

## 13. Debezium heartbeat (v1.6)

Date: 2026-11-30, after section 12. Same folder and stack. Times are Türkiye time (UTC+3) unless marked UTC.

**Tests.** Five new tests in `test_connector_config.py` check that the heartbeat runs every 60 seconds, that `public.debezium_heartbeat` is captured next to `public.orders`, that the heartbeat query writes to that table, that `init.sql` creates it, and that the consumer still reads only the orders topic. Four failed before the change (the fifth guards existing behaviour); after it: 53 passed, 1 skipped, in a separate Linux environment and on Windows. Changing the interval to 300000 turned the interval test red; the change was reverted.

**Upgrade of the running installation.** The publication covers all tables (`puballtables = t`), so the new table needed no publication change. Table created by hand (`CREATE TABLE`), connector configuration updated with `PUT /connectors/orders-cdc-connector/config`. The first read right after the update returned 0 rows; then:

```text
beat_at  20:20:40 UTC
beat_at  20:23:40 UTC      (same second each minute: 60-second interval)
```

**Live: the v1.5 test again, without manual steps.** `SLOT_WAL_ALERT_MB=5`, Connect stopped, 100,000 rows written to `wal_load_test`.

```text
23:27:32  replication_slot_wal_is_bounded and debezium_connector_is_running failed
23:28     active f, restart_lsn 0/2950F50, retained 16,161,616 bytes
23:28     docker compose start connect   (nothing else done after this)
```

| UTC | `active` | `restart_lsn` | `confirmed_flush_lsn` | retained bytes |
|---|---|---|---|---|
| 20:30:12 | t | 0/2951048 | 0/2951048 | 16,297,296 |
| 20:32:11 | t | 0/2951140 | **0/38DBD60** | 16,297,664 |
| 20:34:16 | t | **0/38DBE58** | 0/38DC000 | **1,176** |

```text
23:34:51  all four tasks of cdc_freshness_check: success
```

Same pattern as section 12: Debezium confirmed past the backlog first (by 20:32), and PostgreSQL moved `restart_lsn` one cycle later (by 20:34). This time no `CHECKPOINT` and no test order were needed. My estimate before the test was 2–3 minutes; the measured time from starting Connect to released WAL was 4–6 minutes, because Connect's start-up time comes on top of the heartbeat interval.

Afterwards: `wal_load_test` dropped, `SLOT_WAL_ALERT_MB` removed from `.env`, Airflow recreated.

Not verified: a database with continuous heavy writes to other tables; a heartbeat failure (for example, the table missing) in the live system; the exact time each heartbeat was confirmed.

## Not verified

- A Parquet export failure in the live system (covered only by a unit test).
- Multiple partitions or multiple consumer instances.
- Behaviour after a power loss or a Docker volume reset.
- Slack delivery of alerts (only the log path has been exercised).
- The live pipeline and the Airflow DAGs in CI (they need the Docker Compose stack; verified by hand).
- Re-applying a dead-lettered change (there is no replay tool; the runbook describes a manual path).
- Replication slot: a missing slot or lost WAL in the live system (unit tests only); WAL release under continuous heavy writes to other tables (heartbeat tested on a quiet database only).
- Daily history across several real days: so far one snapshot run on the live data; the multi-day logic is tested only with simulated data.
