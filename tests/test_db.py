import os

import psycopg

DB = os.environ.get(
    "DATABASE_URL",
    "host=localhost port=5434 user=queue password=queue dbname=queue",
)
DB = "host=localhost port=5434 user=queue password=queue dbname=queue"


def test_jobs_table_exists():
    with psycopg.connect(DB) as conn:
        row = conn.execute(
            "SELECT count(*) FROM information_schema.tables WHERE table_name = 'jobs'"
        ).fetchone()
    assert row[0] == 1