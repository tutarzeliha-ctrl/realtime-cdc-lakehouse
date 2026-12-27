"""Health checks for the CDC pipeline.

The evaluate_* functions contain the decision logic and have no I/O, so they can be
unit-tested without Kafka, PostgreSQL or Airflow. The fetch/get functions read the
live systems and import their client libraries lazily.
"""

from __future__ import annotations

import calendar
import os
import time
from dataclasses import dataclass
from decimal import Decimal
from typing import Optional

# ---------------------------------------------------------------------------
# Freshness
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FreshnessResult:
    lag: int
    snapshot_age_seconds: Optional[float]
    stale: bool
    reason: str


def evaluate_freshness(
    lag: int, snapshot_age_seconds: Optional[float], max_age_seconds: float
) -> FreshnessResult:
    """Decide whether the published data is stale.

    Stale means: there are unprocessed messages in Kafka (lag > 0) AND the consumer
    has not published a snapshot for longer than max_age_seconds. A quiet period with
    no new orders (lag == 0) is never stale, however old the snapshot is.
    """
    if lag < 0:
        raise ValueError(f"Consumer lag cannot be negative: {lag}")

    if lag == 0:
        return FreshnessResult(
            lag, snapshot_age_seconds, False, "No unprocessed messages; the consumer is up to date."
        )

    if snapshot_age_seconds is None:
        return FreshnessResult(
            lag,
            None,
            True,
            f"{lag} unprocessed message(s) and no Parquet snapshot has been published.",
        )

    if snapshot_age_seconds > max_age_seconds:
        return FreshnessResult(
            lag,
            snapshot_age_seconds,
            True,
            f"{lag} unprocessed message(s) and the snapshot was last published "
            f"{snapshot_age_seconds / 60:.1f} min ago (limit {max_age_seconds / 60:.0f} min). "
            "The consumer has probably stopped.",
        )

    return FreshnessResult(
        lag,
        snapshot_age_seconds,
        False,
        f"{lag} message(s) in progress; snapshot published {snapshot_age_seconds / 60:.1f} min ago.",
    )


def get_snapshot_age_seconds(path: str, now: Optional[float] = None) -> Optional[float]:
    """Seconds since the Parquet snapshot was last replaced, or None if it does not exist.

    The consumer rewrites the snapshot after every applied message, so its modification
    time is the time of the last applied change.
    """
    try:
        modified = os.stat(path).st_mtime
    except FileNotFoundError:
        return None
    return max(0.0, (time.time() if now is None else now) - modified)


def get_consumer_lag(bootstrap_servers: str, group_id: str, topic: str) -> int:
    """Total number of messages in the topic that the consumer group has not committed."""
    from kafka import KafkaAdminClient, KafkaConsumer, TopicPartition

    consumer = KafkaConsumer(bootstrap_servers=bootstrap_servers, enable_auto_commit=False)
    admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers)
    try:
        partitions = consumer.partitions_for_topic(topic)
        if not partitions:
            raise RuntimeError(f"Topic {topic!r} not found or has no partitions.")
        tps = [TopicPartition(topic, p) for p in sorted(partitions)]
        end = consumer.end_offsets(tps)
        beginning = consumer.beginning_offsets(tps)
        committed = admin.list_consumer_group_offsets(group_id)
        return compute_lag(
            end_offsets={tp.partition: end[tp] for tp in tps},
            beginning_offsets={tp.partition: beginning[tp] for tp in tps},
            committed_offsets={
                tp.partition: meta.offset for tp, meta in committed.items() if tp.topic == topic
            },
        )
    finally:
        consumer.close()
        admin.close()


def compute_lag(end_offsets: dict, beginning_offsets: dict, committed_offsets: dict) -> int:
    """Lag per partition is end offset minus committed offset.

    A partition the group has never committed starts from the beginning offset
    (the consumer uses auto_offset_reset='earliest').
    """
    total = 0
    for partition, end in end_offsets.items():
        committed = committed_offsets.get(partition)
        if committed is None or committed < 0:
            committed = beginning_offsets.get(partition, 0)
        total += max(0, end - committed)
    return total


# ---------------------------------------------------------------------------
# Debezium connector
# ---------------------------------------------------------------------------


def evaluate_connector_status(status: Optional[dict]) -> list[str]:
    """Check a Kafka Connect status response for one connector.

    The freshness rule only sees changes that reached Kafka: if Debezium stops,
    nothing arrives, lag stays 0 and the data looks fresh. This check covers that gap.
    Returns a list of problems; an empty list means the connector and all tasks run.
    """
    if status is None:
        return ["Kafka Connect did not respond: the connect service is probably down."]

    problems = []
    connector_state = (status.get("connector") or {}).get("state", "UNKNOWN")
    if connector_state != "RUNNING":
        problems.append(f"Connector {status.get('name', '?')!r} is {connector_state}.")

    tasks = status.get("tasks") or []
    if not tasks:
        problems.append("Connector has no tasks: no changes are being captured.")
    for task in tasks:
        if task.get("state") != "RUNNING":
            reason = (task.get("trace") or "").strip().splitlines()[:1]
            problems.append(
                f"Task {task.get('id')} is {task.get('state', 'UNKNOWN')}"
                + (f": {reason[0]}" if reason else ".")
            )
    return problems


def fetch_connector_status(connect_url: str, connector: str, timeout: float = 10) -> Optional[dict]:
    """Status of a connector from the Kafka Connect REST API, or None if Connect is unreachable."""
    import json
    import urllib.error
    import urllib.request

    url = f"{connect_url.rstrip('/')}/connectors/{connector}/status"
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            return json.load(response)
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return {"name": connector, "connector": {"state": "NOT REGISTERED"}, "tasks": []}
        raise
    except (urllib.error.URLError, TimeoutError, ConnectionError):
        return None


# ---------------------------------------------------------------------------
# Source reconciliation
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Totals:
    row_count: int
    total_amount: Decimal


def evaluate_reconciliation(source: Totals, snapshot: Totals) -> list[str]:
    """Compare live orders in PostgreSQL with non-deleted orders in the Parquet snapshot.

    PostgreSQL removes deleted orders; the snapshot keeps them as soft-deleted rows.
    Only non-deleted snapshot rows are therefore comparable. Returns a list of
    mismatch descriptions; an empty list means the two sides agree.
    """
    problems = []
    if source.row_count != snapshot.row_count:
        problems.append(
            f"Row count differs: PostgreSQL {source.row_count}, snapshot {snapshot.row_count}."
        )
    if source.total_amount != snapshot.total_amount:
        problems.append(
            f"Total amount differs: PostgreSQL {source.total_amount}, snapshot {snapshot.total_amount}."
        )
    return problems


def fetch_source_totals(host: str, port: int, dbname: str, user: str, password: str) -> Totals:
    import psycopg

    with psycopg.connect(host=host, port=port, dbname=dbname, user=user, password=password) as conn:
        row = conn.execute(
            "SELECT count(*), coalesce(sum(amount), 0) FROM public.orders"
        ).fetchone()
    return Totals(int(row[0]), Decimal(row[1]))


def fetch_snapshot_totals(parquet_path: str) -> Totals:
    import duckdb

    con = duckdb.connect()
    try:
        row = con.execute(
            "SELECT count(*), coalesce(sum(amount), 0) FROM read_parquet(?) WHERE NOT is_deleted",
            [parquet_path],
        ).fetchone()
    finally:
        con.close()
    return Totals(int(row[0]), Decimal(row[1]))


# ---------------------------------------------------------------------------
# Dead letters
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DeadLetterResult:
    total: int
    recent: int
    alert: bool
    reason: str


def evaluate_dead_letters(
    dead_lettered_at: list[str], now: float, window_seconds: float
) -> DeadLetterResult:
    """Alert only on messages dead-lettered within the window.

    The check runs every 5 minutes with a 15-minute window, so a new dead letter is
    reported by up to three runs and then the check turns green again. Older rows stay
    in the table for investigation but do not keep the alert red.
    """
    recent = 0
    for value in dead_lettered_at:
        ts = calendar.timegm(time.strptime(value, "%Y-%m-%dT%H:%M:%SZ"))
        if now - ts <= window_seconds:
            recent += 1
    total = len(dead_lettered_at)
    if recent:
        return DeadLetterResult(
            total,
            recent,
            True,
            f"{recent} message(s) dead-lettered in the last {window_seconds / 60:.0f} min "
            f"({total} in total). The consumer skipped them; inspect cdc_dead_letters.",
        )
    return DeadLetterResult(total, 0, False, f"No new dead letters ({total} older in total).")


def fetch_dead_letter_times(path: str) -> list[str]:
    """dead_lettered_at values from the consumer's Parquet export; empty if none were written yet."""
    if not os.path.exists(path):
        return []
    import duckdb

    escaped = path.replace("'", "''")
    rows = (
        duckdb.connect()
        .execute(f"SELECT dead_lettered_at FROM read_parquet('{escaped}')")
        .fetchall()
    )
    return [row[0] for row in rows]


# ---------------------------------------------------------------------------
# Replication slot (v1.5)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SlotResult:
    found: bool
    active: Optional[bool]
    retained_bytes: Optional[int]
    alert: bool
    reason: str


def evaluate_replication_slot(
    slot: Optional[dict], slot_name: str, max_retained_bytes: int
) -> SlotResult:
    """Decide whether the Debezium replication slot puts the source database at risk.

    PostgreSQL keeps every WAL segment the slot has not confirmed. If Debezium stops or
    falls behind while orders keep arriving, that WAL grows until the disk is full.
    The rule is based on bytes, not on how long the slot has been inactive: an inactive
    slot on a quiet database retains almost nothing, and a busy database can produce
    gigabytes in minutes. A stopped connector is reported by the connector check.
    """
    if slot is None:
        return SlotResult(
            False,
            None,
            None,
            True,
            f"Replication slot {slot_name!r} does not exist. Debezium cannot resume from "
            "where it stopped; changes made since then are not captured.",
        )

    active = slot.get("active")
    retained = slot.get("retained_bytes")
    state = "active" if active else "inactive"

    if slot.get("wal_status") == "lost" or retained is None:
        return SlotResult(
            True,
            active,
            retained,
            True,
            f"Replication slot {slot_name!r} has lost WAL it still needed (wal_status="
            f"{slot.get('wal_status')!r}). Debezium cannot resume without a new snapshot.",
        )

    retained_mb = retained / (1024 * 1024)
    limit_mb = max_retained_bytes / (1024 * 1024)
    if retained > max_retained_bytes:
        return SlotResult(
            True,
            active,
            retained,
            True,
            f"Replication slot {slot_name!r} ({state}) retains {retained_mb:.1f} MB of WAL "
            f"(limit {limit_mb:.0f} MB). Debezium is not confirming changes; the source "
            "database disk keeps growing.",
        )

    return SlotResult(
        True,
        active,
        retained,
        False,
        f"Replication slot {slot_name!r} ({state}) retains {retained_mb:.1f} MB of WAL "
        f"(limit {limit_mb:.0f} MB).",
    )


def fetch_replication_slot(
    host: str, port: int, dbname: str, user: str, password: str, slot_name: str
) -> Optional[dict]:
    """Read one slot from pg_replication_slots; None if it does not exist."""
    import psycopg

    query = """
        SELECT active,
               pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint AS retained_bytes,
               wal_status
        FROM pg_replication_slots
        WHERE slot_name = %s
    """
    with psycopg.connect(host=host, port=port, dbname=dbname, user=user, password=password) as conn:
        row = conn.execute(query, (slot_name,)).fetchone()
    if row is None:
        return None
    return {"active": row[0], "retained_bytes": row[1], "wal_status": row[2]}
