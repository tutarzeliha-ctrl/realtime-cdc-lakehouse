"""Summaries of the consumer's per-message timings (bench metrics CSV).

Pure functions, no Kafka or PostgreSQL needed, so they are unit-tested offline
(test_bench.py).
"""

from __future__ import annotations

import csv
import math
from pathlib import Path
from typing import Iterable, Optional


def percentile(values: list[float], pct: float) -> Optional[float]:
    """Nearest-rank percentile (pct 0-100). None for an empty list."""
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, math.ceil(pct / 100 * len(ordered)))
    return ordered[rank - 1]


def read_metrics(path: str | Path) -> list[dict]:
    """Rows of a metrics CSV, numbers converted; empty cells become None."""
    rows = []
    with open(path, newline="", encoding="utf-8") as fh:
        for raw in csv.DictReader(fh):
            row = {}
            for key, value in raw.items():
                if value in ("", None):
                    row[key] = None
                elif key in (
                    "offset",
                    "messages_applied",
                    "source_ts_ms",
                    "kafka_ts_ms",
                    "done_ts_ms",
                    "batch_size",
                ):
                    row[key] = int(value)
                else:
                    row[key] = float(value)
            rows.append(row)
    return rows


def _stats(values: Iterable[float]) -> dict:
    values = [v for v in values if v is not None]
    if not values:
        return {"count": 0}
    return {
        "count": len(values),
        "p50": percentile(values, 50),
        "p95": percentile(values, 95),
        "p99": percentile(values, 99),
        "max": max(values),
    }


def summarize_drain(rows: list[dict]) -> dict:
    """Throughput and time per step for a drain run (a backlog processed from the start).

    Throughput is measured from the first to the last finished message, so consumer
    start-up and joining the group are not counted. Latency is not reported here: in a
    drain the last message waited behind all the others, so its latency measures the
    queue, not the consumer.
    """
    if not rows:
        return {"messages": 0}
    done = [r["done_ts_ms"] for r in rows]
    span_s = (max(done) - min(done)) / 1000
    summary = {
        "messages": len(rows),
        "duration_s": round(span_s, 3),
        "throughput_msg_per_s": round((len(rows) - 1) / span_s, 2) if span_s > 0 else None,
        "db_ms": _stats(r["db_ms"] for r in rows),
        "export_ms": _stats(r["export_ms"] for r in rows),
        "commit_ms": _stats(r["commit_ms"] for r in rows),
        "total_ms": _stats(r["total_ms"] for r in rows),
    }
    total = sum(r["total_ms"] for r in rows)
    summary["share_of_time"] = {
        step: round(sum(r[f"{step}_ms"] for r in rows) / total, 3) if total else None
        for step in ("db", "export", "commit")
    }
    summary["export_ms_by_table_size"] = export_by_table_size(rows)
    summary["batches"] = count_batches(rows)
    return summary


def count_batches(rows: list[dict]) -> Optional[int]:
    """Number of DuckDB transactions in the run. A batch of n messages writes n rows with
    batch_size n; runs from before v2.0.2 have no batch_size and count one per message."""
    if not rows:
        return 0
    return round(sum(1 / (r.get("batch_size") or 1) for r in rows))


def export_by_table_size(rows: list[dict], bucket: int = 1000) -> list[dict]:
    """Median export time per block of `bucket` applied messages.

    In a benchmark every message inserts a new row into an empty DuckDB file, so
    messages_applied is the number of rows the export has to write.
    """
    buckets: dict[int, list[float]] = {}
    for r in rows:
        key = (r["messages_applied"] - 1) // bucket
        buckets.setdefault(key, []).append(r["export_ms"])
    return [
        {
            "rows_from": k * bucket + 1,
            "rows_to": k * bucket + len(v),
            "export_ms_p50": percentile(v, 50),
        }
        for k, v in sorted(buckets.items())
    ]


def summarize_latency(rows: list[dict], from_offset: int = 0) -> dict:
    """End-to-end latency for a steady-rate run: PostgreSQL commit (source.ts_ms) to the
    moment the consumer committed the Kafka offset (done_ts_ms).

    The two times come from different clocks (the PostgreSQL container and the host).
    Negative values mean the clocks disagree; they are counted and reported, not dropped
    silently.
    """
    picked = [r for r in rows if r["offset"] >= from_offset and r["source_ts_ms"] is not None]
    latencies = [r["done_ts_ms"] - r["source_ts_ms"] for r in picked]
    return {
        "messages": len(picked),
        "e2e_latency_ms": _stats(latencies),
        "negative_latencies": sum(1 for v in latencies if v < 0),
        "processing_ms": _stats(r["total_ms"] for r in picked),
        "batches": count_batches(picked),
    }


def max_batch_ms(rows: list[dict]) -> Optional[float]:
    """Longest single DuckDB transaction + export + Kafka commit in the run. Batch rows
    carry the batch time divided by the batch size, so it is multiplied back."""
    if not rows:
        return None
    return max(r["total_ms"] * (r.get("batch_size") or 1) for r in rows)


def summarize_overload(samples: list[dict], load_ended_s: float) -> dict:
    """samples: one dict per second with t_s, lag, rss_mb. Lag that grows while the load
    runs and falls to 0 after it is backpressure held in Kafka; a flat RSS shows that it
    was not held in the consumer's memory."""
    if not samples:
        return {"samples": 0}
    lags = [x["lag"] for x in samples]
    rss = [x["rss_mb"] for x in samples if x.get("rss_mb") is not None]
    peak = max(samples, key=lambda x: x["lag"])
    drained_at = next(
        (x["t_s"] for x in samples if x["t_s"] >= load_ended_s and x["lag"] == 0), None
    )
    return {
        "samples": len(samples),
        "max_lag": max(lags),
        "max_lag_at_s": peak["t_s"],
        "load_ended_at_s": round(load_ended_s, 1),
        "lag_zero_at_s": drained_at,
        "drain_after_load_s": None if drained_at is None else round(drained_at - load_ended_s, 1),
        "rss_mb_min": round(min(rss), 1) if rss else None,
        "rss_mb_max": round(max(rss), 1) if rss else None,
    }
