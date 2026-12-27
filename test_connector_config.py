"""Guards for the Debezium heartbeat configuration (v1.6).

Without a heartbeat, WAL written to tables Debezium does not capture is kept on disk
until the next change on `orders` (docs/VERIFICATION.md, section 12). These tests fail
if the heartbeat settings are removed or no longer point at a captured table.
"""

import json
import re
from pathlib import Path

import lakehouse_consumer

ROOT = Path(__file__).resolve().parent
HEARTBEAT_TABLE = "public.debezium_heartbeat"


def _config() -> dict:
    return json.loads((ROOT / "postgres-connector.json").read_text(encoding="utf-8"))["config"]


def test_heartbeat_runs_every_60_seconds():
    assert _config().get("heartbeat.interval.ms") == "60000"


def test_heartbeat_table_is_captured_next_to_orders():
    captured = [t.strip() for t in _config()["table.include.list"].split(",")]
    assert "public.orders" in captured
    assert HEARTBEAT_TABLE in captured


def test_heartbeat_query_writes_to_the_captured_table():
    # Debezium confirms a position only after it processes a change on a captured table,
    # so the heartbeat must write to one of them.
    query = _config().get("heartbeat.action.query", "")
    assert re.search(
        r"\b(INSERT\s+INTO|UPDATE)\s+" + re.escape(HEARTBEAT_TABLE) + r"\b", query, re.IGNORECASE
    )


def test_init_sql_creates_the_heartbeat_table():
    init_sql = (ROOT / "init.sql").read_text(encoding="utf-8")
    assert re.search(
        r"CREATE TABLE IF NOT EXISTS\s+" + re.escape(HEARTBEAT_TABLE), init_sql, re.IGNORECASE
    )


def test_consumer_still_reads_only_the_orders_topic():
    # Heartbeat changes go to their own topic; the consumer must not start applying them.
    assert lakehouse_consumer.DEFAULT_TOPIC == "dbserver1.public.orders"
