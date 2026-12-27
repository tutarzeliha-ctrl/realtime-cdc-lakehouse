"""Airflow DAGs that operate the CDC pipeline.

cdc_freshness_check  every 5 minutes: fails when Debezium or the consumer has stopped,
                     when the consumer dead-lettered a message in the last 15 minutes,
                     or when the replication slot retains more WAL than the limit.
daily_analytics      once a day: connector + freshness gates -> dbt build -> source reconciliation.
"""

from __future__ import annotations

import os
import time
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException

import pipeline_checks as checks
from alerts import notify_failure

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
CONNECT_URL = os.environ.get("CONNECT_URL", "http://connect:8083")
CONNECTOR_NAME = os.environ.get("CONNECTOR_NAME", "orders-cdc-connector")
CONSUMER_GROUP = os.environ.get("CDC_CONSUMER_GROUP", "lakehouse-cdc-consumer-v1")
CDC_TOPIC = os.environ.get("CDC_TOPIC", "dbserver1.public.orders")
SNAPSHOT_PATH = os.environ.get("SNAPSHOT_PATH", "/opt/project/orders_snapshot.parquet")
MAX_AGE_SECONDS = float(os.environ.get("FRESHNESS_MAX_AGE_MINUTES", "10")) * 60
DEAD_LETTER_PATH = os.environ.get("DEAD_LETTER_PATH", "/opt/project/dead_letters.parquet")
DEAD_LETTER_WINDOW_SECONDS = float(os.environ.get("DEAD_LETTER_WINDOW_MINUTES", "15")) * 60
SLOT_NAME = os.environ.get("REPLICATION_SLOT_NAME", "orders_cdc_slot")
SLOT_MAX_RETAINED_BYTES = int(float(os.environ.get("SLOT_WAL_ALERT_MB", "1024")) * 1024 * 1024)
DBT_PROJECT_DIR = os.environ.get("DBT_PROJECT_DIR", "/opt/project/analytics")
DBT_BIN = os.environ.get("DBT_BIN", "/opt/dbt_venv/bin/dbt")

PG = dict(
    host=os.environ.get("PG_HOST", "postgres"),
    port=int(os.environ.get("PG_PORT", "5432")),
    dbname=os.environ.get("PG_DB", "app_db"),
    user=os.environ.get("PG_USER", "app_user"),
    password=os.environ.get("PG_PASSWORD", ""),
)


def check_freshness() -> dict:
    lag = checks.get_consumer_lag(KAFKA_BOOTSTRAP, CONSUMER_GROUP, CDC_TOPIC)
    age = checks.get_snapshot_age_seconds(SNAPSHOT_PATH)
    result = checks.evaluate_freshness(lag, age, MAX_AGE_SECONDS)
    print(result.reason)
    if result.stale:
        # Fail without retrying: a stopped consumer will not recover by waiting a minute.
        raise AirflowFailException(f"Stale data: {result.reason}")
    return {"lag": result.lag, "snapshot_age_seconds": result.snapshot_age_seconds}


def check_connector() -> str:
    problems = checks.evaluate_connector_status(
        checks.fetch_connector_status(CONNECT_URL, CONNECTOR_NAME)
    )
    if problems:
        raise AirflowFailException("Debezium is not capturing changes: " + " ".join(problems))
    print(f"Connector {CONNECTOR_NAME!r} and its tasks are RUNNING.")
    return "RUNNING"


def check_dead_letters() -> dict:
    result = checks.evaluate_dead_letters(
        checks.fetch_dead_letter_times(DEAD_LETTER_PATH), time.time(), DEAD_LETTER_WINDOW_SECONDS
    )
    print(result.reason)
    if result.alert:
        raise AirflowFailException(result.reason)
    return {"dead_letters_total": result.total}


def check_replication_slot() -> dict:
    result = checks.evaluate_replication_slot(
        checks.fetch_replication_slot(**PG, slot_name=SLOT_NAME), SLOT_NAME, SLOT_MAX_RETAINED_BYTES
    )
    print(result.reason)
    if result.alert:
        raise AirflowFailException(result.reason)
    return {"active": result.active, "retained_bytes": result.retained_bytes}


@dag(
    dag_id="cdc_freshness_check",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"on_failure_callback": notify_failure, "retries": 0},
    tags=["cdc", "monitoring"],
)
def cdc_freshness_check():

    @task
    def consumer_is_up_to_date() -> dict:
        return check_freshness()

    @task
    def debezium_connector_is_running() -> str:
        # Without this check a stopped connector looks healthy: no messages arrive, lag stays 0.
        return check_connector()

    @task
    def no_new_dead_letters() -> dict:
        # The consumer keeps going past a bad message; this is how a person finds out.
        return check_dead_letters()

    @task
    def replication_slot_wal_is_bounded() -> dict:
        # PostgreSQL keeps all WAL the slot has not confirmed; this protects the source disk.
        return check_replication_slot()

    consumer_is_up_to_date()
    debezium_connector_is_running()
    no_new_dead_letters()
    replication_slot_wal_is_bounded()


@dag(
    dag_id="daily_analytics",
    schedule="0 6 * * *",  # 06:00 UTC = 09:00 in Türkiye
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"on_failure_callback": notify_failure, "retries": 0},
    tags=["dbt", "analytics"],
)
def daily_analytics():

    @task
    def connector_gate() -> str:
        return check_connector()

    @task
    def freshness_gate() -> dict:
        # If the data is stale, this task fails and dbt build does not run:
        # no daily history is recorded from a stale snapshot.
        return check_freshness()

    dbt_build = BashOperator(
        task_id="dbt_build",
        # The analytics/ folder is shared with dbt runs on the Windows host. The container
        # keeps its own target/log folders and skips partial parsing, so it never reads
        # parse state written by another dbt installation.
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && {DBT_BIN} build --profiles-dir . "
            "--target-path /opt/airflow/dbt/target --log-path /opt/airflow/dbt/logs --no-partial-parse"
        ),
        env={"DBT_SEND_ANONYMOUS_USAGE_STATS": "False"},
        append_env=True,
    )

    @task(retries=2, retry_delay=timedelta(minutes=1))
    def reconcile_source_with_snapshot() -> dict:
        # Retried because an order written between the two reads causes a short-lived difference.
        source = checks.fetch_source_totals(**PG)
        snapshot = checks.fetch_snapshot_totals(SNAPSHOT_PATH)
        problems = checks.evaluate_reconciliation(source, snapshot)
        if problems:
            raise ValueError(" ".join(problems))
        print(
            f"PostgreSQL and snapshot agree: {source.row_count} orders, total {source.total_amount}."
        )
        return {"orders": source.row_count, "total_amount": str(source.total_amount)}

    [connector_gate(), freshness_gate()] >> dbt_build >> reconcile_source_with_snapshot()


cdc_freshness_check()
daily_analytics()
