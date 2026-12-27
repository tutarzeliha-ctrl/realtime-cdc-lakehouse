"""Shared helpers for the benchmark scripts: PostgreSQL through psql in the compose
container, Kafka end offsets, and starting a separate consumer for a run."""

from __future__ import annotations

import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RESULTS_DIR = ROOT / "bench" / "results"

BENCH_TABLE = "public.bench_orders"
BENCH_TOPIC = "dbserver1.public.bench_orders"
BENCH_ID_START = 9_000_000
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")

PSQL = [
    "docker",
    "compose",
    "exec",
    "-T",
    "postgres",
    "psql",
    "-U",
    "app_user",
    "-d",
    "app_db",
    "-v",
    "ON_ERROR_STOP=1",
    "-q",
    "-A",
    "-t",
]


def psql(sql: str) -> str:
    """Run SQL in the PostgreSQL container and return its output."""
    proc = subprocess.run(PSQL, input=sql, cwd=ROOT, capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"psql failed:\n{proc.stderr}")
    return proc.stdout.strip()


def next_bench_id() -> int:
    last = psql(f"SELECT COALESCE(MAX(order_id), {BENCH_ID_START - 1}) FROM {BENCH_TABLE};")
    return int(last) + 1


def topic_end_offset(topic: str = BENCH_TOPIC) -> int:
    """Offset after the last message in partition 0 (the topic has one partition)."""
    from kafka import KafkaConsumer
    from kafka.structs import TopicPartition

    consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP, api_version=(2, 6, 0))
    try:
        tp = TopicPartition(topic, 0)
        return int(consumer.end_offsets([tp])[tp])
    finally:
        consumer.close()


def wait_for_end_offset(target: int, timeout_s: float = 300, topic: str = BENCH_TOPIC) -> int:
    """Wait until Debezium has published `target` messages to the topic."""
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        end = topic_end_offset(topic)
        if end >= target:
            return end
        time.sleep(1)
    raise TimeoutError(f"{topic} reached {topic_end_offset(topic)} messages, expected {target}")


def new_run_dir(kind: str) -> Path:
    run_dir = RESULTS_DIR / f"{datetime.now():%Y-%m-%d_%H%M%S}_{kind}"
    run_dir.mkdir(parents=True, exist_ok=False)
    return run_dir


def start_consumer(
    run_dir: Path,
    auto_offset_reset: str = "earliest",
    batch_max_messages: int = 1,
    batch_max_wait_ms: int = 1000,
    extra_env: dict | None = None,
) -> subprocess.Popen:
    """The normal consumer, pointed at the bench topic with its own group, DuckDB file and
    Parquet file, so the real lakehouse state is never touched. batch_max_messages 1 =
    one message at a time (the v2.0.1 baseline)."""
    env = {
        **os.environ,
        "KAFKA_TOPIC": BENCH_TOPIC,
        "KAFKA_GROUP_ID": f"bench-{run_dir.name}",
        "KAFKA_AUTO_OFFSET_RESET": auto_offset_reset,
        "DUCKDB_PATH": str(run_dir / "bench.duckdb"),
        "PARQUET_PATH": str(run_dir / "bench_snapshot.parquet"),
        "BENCH_METRICS_PATH": str(run_dir / "metrics.csv"),
        "BATCH_MAX_MESSAGES": str(batch_max_messages),
        "BATCH_MAX_WAIT_MS": str(batch_max_wait_ms),
        **(extra_env or {}),
    }
    # Appended, so a restarted consumer (recovery tests) keeps the log of the one before.
    log = open(run_dir / "consumer.log", "a", encoding="utf-8")
    return subprocess.Popen(
        [sys.executable, str(ROOT / "lakehouse_consumer.py")],
        cwd=ROOT,
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
    )


def count_metric_rows(run_dir: Path) -> int:
    path = run_dir / "metrics.csv"
    if not path.exists():
        return 0
    with open(path, encoding="utf-8") as fh:
        return max(0, sum(1 for _ in fh) - 1)


def stop(proc: subprocess.Popen) -> None:
    """Stop the consumer and any child process, and wait until they are gone. On Windows a
    venv's python.exe starts the real interpreter as a child; until that child has exited
    it holds the lock on the DuckDB file, and reading the file fails."""
    import psutil

    try:
        children = psutil.Process(proc.pid).children(recursive=True)
    except psutil.NoSuchProcess:
        children = []
    proc.terminate()
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
    for child in children:
        try:
            child.kill()
        except psutil.NoSuchProcess:
            pass
    psutil.wait_procs(children, timeout=15)


def kill_tree(proc: subprocess.Popen) -> None:
    """Hard kill of the consumer and its children, with no chance to clean up (SIGKILL on
    Linux, TerminateProcess on Windows): what a power cut or an OOM kill does."""
    import psutil

    try:
        parent = psutil.Process(proc.pid)
        procs = parent.children(recursive=True) + [parent]
    except psutil.NoSuchProcess:
        return
    for p in procs:
        try:
            p.kill()
        except psutil.NoSuchProcess:
            pass
    psutil.wait_procs(procs, timeout=15)


def set_group_offset(group_id: str, offset: int, topic: str = BENCH_TOPIC) -> None:
    """Start a new consumer group at `offset`, so a recovery run reads only its own rows.
    Uses manual assignment: the group is not joined, so nothing is rebalanced."""
    from kafka import KafkaConsumer
    from kafka.structs import OffsetAndMetadata, TopicPartition

    tp = TopicPartition(topic, 0)
    client = KafkaConsumer(
        bootstrap_servers=BOOTSTRAP,
        group_id=group_id,
        enable_auto_commit=False,
        api_version=(2, 6, 0),
    )
    try:
        client.assign([tp])
        client.commit({tp: OffsetAndMetadata(offset, "")})
    finally:
        client.close()


def committed_offset(group_id: str, topic: str = BENCH_TOPIC) -> int | None:
    from kafka import KafkaConsumer
    from kafka.structs import TopicPartition

    tp = TopicPartition(topic, 0)
    client = KafkaConsumer(
        bootstrap_servers=BOOTSTRAP,
        group_id=group_id,
        enable_auto_commit=False,
        api_version=(2, 6, 0),
    )
    try:
        return client.committed(tp)
    finally:
        client.close()
