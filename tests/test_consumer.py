import json
import os

import pytest

from pulse.consumer import COLUMNS, to_row, write_batch

MSG = {
    "vehicle_id": "y1234", "updated_at": "2026-12-27T15:39:43-05:00", "route_id": "Red",
    "trip_id": "t1", "stop_id": "70061", "direction_id": 1, "current_status": "STOPPED_AT",
    "current_stop_sequence": 10, "latitude": 42.39, "longitude": -71.14, "bearing": 135.0,
    "speed": None, "occupancy_status": None, "label": "1850", "fetched_at": "2026-12-27T20:39:45+00:00",
}


def test_to_row_keeps_column_order():
    row = to_row(json.dumps(MSG).encode())
    assert row == tuple(MSG[c] for c in COLUMNS)


@pytest.mark.parametrize("bad", [b"not json", b"[]", json.dumps({"vehicle_id": "x"}).encode(), b"null"])
def test_to_row_rejects_malformed(bad):
    assert to_row(bad) is None


# --- integration: needs Postgres (docker compose up -d postgres) ---
PG_DSN = os.getenv("TEST_PG_DSN", "postgresql://pulse:pulse@localhost:5432/pulse")


@pytest.fixture
def conn():
    psycopg = pytest.importorskip("psycopg")
    try:
        c = psycopg.connect(PG_DSN, autocommit=True, connect_timeout=2)
    except Exception:
        pytest.skip("Postgres not running")
    c.execute("CREATE SCHEMA IF NOT EXISTS test_raw")
    c.execute("DROP TABLE IF EXISTS test_raw.vehicle_positions")
    c.execute("CREATE TABLE test_raw.vehicle_positions (LIKE raw.vehicle_positions INCLUDING ALL)")
    c.execute("SET search_path TO test_raw")
    yield c
    c.execute("DROP SCHEMA test_raw CASCADE")
    c.close()


def test_replaying_a_batch_writes_no_duplicates(conn, monkeypatch):
    import pulse.consumer as consumer
    monkeypatch.setattr(consumer, "INSERT_SQL", consumer.INSERT_SQL.replace("raw.vehicle_positions", "test_raw.vehicle_positions"))
    rows = [to_row(json.dumps({**MSG, "updated_at": f"2026-12-27T15:39:4{i}-05:00"}).encode()) for i in range(5)]
    assert consumer.write_batch(conn, rows) == 5
    assert consumer.write_batch(conn, rows) == 0          # Kafka redelivery after a crash
    assert consumer.write_batch(conn, rows[:2] + [to_row(json.dumps({**MSG, "updated_at": "2026-12-27T16:00:00-05:00"}).encode())]) == 1
    assert conn.execute("SELECT count(*) FROM test_raw.vehicle_positions").fetchone()[0] == 6
