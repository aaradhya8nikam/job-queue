import os

import psycopg
import pytest
from fastapi.testclient import TestClient

from app.api import app
from app.reaper import REAP_SQL
from app.worker import claim_job

DB = os.environ.get(
    "DATABASE_URL",
    "host=localhost port=5434 user=queue password=queue dbname=queue",
)


@pytest.fixture
def conn():
    with psycopg.connect(DB, autocommit=True) as c:
        c.execute("TRUNCATE jobs, effects RESTART IDENTITY")
        yield c


def test_each_job_is_claimed_once(conn):
    conn.execute("INSERT INTO jobs (type) SELECT 'record' FROM generate_series(1,3)")
    ids = [claim_job(conn, f"w{i}")[0] for i in range(3)]
    assert len(set(ids)) == 3
    assert claim_job(conn, "w9") is None


def test_expired_lease_goes_to_retry(conn):
    conn.execute(
        "INSERT INTO jobs (type, status, worker_id, lease_expires_at, attempts) "
        "VALUES ('record', 'running', 'gone', now() - interval '1 minute', 1)"
    )
    conn.execute(REAP_SQL)
    row = conn.execute("SELECT status, worker_id FROM jobs").fetchone()
    assert row == ("waiting_retry", None)


def test_job_dies_after_max_attempts(conn):
    conn.execute(
        "INSERT INTO jobs (type, status, worker_id, lease_expires_at, attempts, max_attempts) "
        "VALUES ('record', 'running', 'gone', now() - interval '1 minute', 5, 5)"
    )
    conn.execute(REAP_SQL)
    assert conn.execute("SELECT status FROM jobs").fetchone()[0] == "dead"


def test_same_idempotency_key_makes_one_job(conn):
    client = TestClient(app)
    body = {"type": "record", "idempotency_key": "k1"}
    first = client.post("/jobs", json=body).json()
    second = client.post("/jobs", json=body).json()
    assert first["created"] is True
    assert second["created"] is False
    assert first["id"] == second["id"]
    assert conn.execute("SELECT count(*) FROM jobs").fetchone()[0] == 1