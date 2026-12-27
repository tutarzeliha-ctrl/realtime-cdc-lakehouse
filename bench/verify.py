"""Row-by-row check of a bench run: every row PostgreSQL has in a range of order_ids is in
the run's DuckDB file exactly once, with the same amount and status, and nothing else is.

Counting messages shows that each one was processed; this shows that what landed in DuckDB
is what PostgreSQL holds. Used by run_overload.py, and by the crash tests of v2.0.4.
"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

from bench.common import BENCH_TABLE, psql


def normalize(rows) -> dict:
    """order_id -> (amount with 3 decimals, status). Values from psql arrive as text."""
    return {
        int(order_id): (str(Decimal(str(amount)).quantize(Decimal("0.001"))), str(status))
        for order_id, amount, status in rows
    }


def compare(source: dict, target: dict) -> dict:
    """Missing (in the source, not in the target), extra (the other way) and changed rows."""
    missing = sorted(set(source) - set(target))
    extra = sorted(set(target) - set(source))
    changed = sorted(k for k in set(source) & set(target) if source[k] != target[k])
    return {
        "source_rows": len(source),
        "target_rows": len(target),
        "missing": len(missing),
        "extra": len(extra),
        "changed": len(changed),
        "examples": {"missing": missing[:5], "extra": extra[:5], "changed": changed[:5]},
        "ok": not (missing or extra or changed),
    }


def postgres_rows(first_id: int, last_id: int) -> dict:
    out = psql(
        f"SELECT order_id, amount, status FROM {BENCH_TABLE} "
        f"WHERE order_id BETWEEN {first_id} AND {last_id} ORDER BY order_id;"
    )
    rows = [line.split("|") for line in out.splitlines() if line.strip()]
    return normalize(rows)


def duckdb_rows(duckdb_path: str | Path, first_id: int, last_id: int) -> dict:
    """Read after the consumer has stopped (DuckDB allows one writer at a time). Opened
    read-write on purpose: a consumer that was stopped hard may leave committed changes in
    the write-ahead log, and opening the file applies them, as the consumer's restart would."""
    import duckdb

    conn = duckdb.connect(str(duckdb_path))
    try:
        dupes = conn.execute(
            "SELECT order_id FROM orders WHERE order_id BETWEEN ? AND ? "
            "GROUP BY order_id HAVING COUNT(*) > 1 LIMIT 1",
            [first_id, last_id],
        ).fetchall()
        if dupes:  # cannot happen with the primary key; checked so the claim is tested
            raise AssertionError(f"duplicate order_id in DuckDB: {dupes[0][0]}")
        rows = conn.execute(
            "SELECT order_id, amount, status FROM orders "
            "WHERE order_id BETWEEN ? AND ? AND NOT is_deleted",
            [first_id, last_id],
        ).fetchall()
    finally:
        conn.close()
    return normalize(rows)


def verify_run(duckdb_path: str | Path, first_id: int, last_id: int) -> dict:
    return compare(postgres_rows(first_id, last_id), duckdb_rows(duckdb_path, first_id, last_id))
