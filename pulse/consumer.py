"""Read vehicle positions from Kafka and write them to Postgres.

  python -m pulse.consumer

Delivery: at-least-once from Kafka + idempotent writes in Postgres.
  - Offsets are committed only AFTER the database transaction commits,
    so a crash never loses messages (they are re-read on restart).
  - Rows are keyed on (vehicle_id, updated_at) with ON CONFLICT DO NOTHING,
    so re-reading a message never creates a duplicate row.
"""
from __future__ import annotations

import json
import logging
import signal

import psycopg
from confluent_kafka import Consumer, KafkaError

from . import config

log = logging.getLogger("consumer")

COLUMNS = (
    "vehicle_id", "updated_at", "route_id", "trip_id", "stop_id", "direction_id",
    "current_status", "current_stop_sequence", "latitude", "longitude", "bearing",
    "speed", "occupancy_status", "label", "fetched_at",
)
INSERT_SQL = (
    f"INSERT INTO raw.vehicle_positions ({', '.join(COLUMNS)}) "
    f"VALUES ({', '.join(['%s'] * len(COLUMNS))}) "
    "ON CONFLICT (vehicle_id, updated_at) DO NOTHING"
)


def to_row(value: bytes) -> tuple | None:
    """Decode one message into a row tuple. Returns None for malformed messages."""
    try:
        d = json.loads(value)
        if not isinstance(d, dict) or not d.get("vehicle_id") or not d.get("updated_at"):
            return None
        return tuple(d.get(c) for c in COLUMNS)
    except (ValueError, TypeError):
        return None


def write_batch(conn: psycopg.Connection, rows: list[tuple]) -> int:
    """Insert rows in one transaction; returns how many were new."""
    with conn.transaction(), conn.cursor() as cur:
        cur.executemany(INSERT_SQL, rows)
        return cur.rowcount  # psycopg 3 sums affected rows across executemany


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    consumer = Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "group.id": config.CONSUMER_GROUP,
        "enable.auto.commit": False,      # we commit after the DB write
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([config.TOPIC_VEHICLES])
    conn = psycopg.connect(config.PG_DSN, autocommit=True)
    running = True

    def stop(*_):
        nonlocal running
        running = False
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    bad = 0
    try:
        while running:
            msgs = consumer.consume(num_messages=config.BATCH_SIZE, timeout=1.0)
            if not msgs:
                continue
            rows = []
            for m in msgs:
                if m.error():
                    if m.error().code() != KafkaError._PARTITION_EOF:
                        log.warning("kafka error: %s", m.error())
                    continue
                row = to_row(m.value())
                if row is None:
                    bad += 1
                    continue
                rows.append(row)
            if rows:
                n = write_batch(conn, rows)
                log.info("wrote %d/%d rows (%d malformed so far)", n, len(rows), bad)
            consumer.commit(asynchronous=False)   # only after the DB commit
    finally:
        consumer.close()
        conn.close()
        log.info("stopped")


if __name__ == "__main__":
    main()
