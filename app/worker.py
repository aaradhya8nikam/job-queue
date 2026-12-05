import os
import sys

import psycopg

DB = os.environ.get(
    "DATABASE_URL",
    "host=localhost port=5434 user=queue password=queue dbname=queue",
)

CLAIM_SQL = """
UPDATE jobs
SET status = 'running',
    worker_id = %s,
    lease_expires_at = now() + interval '30 seconds',
    attempts = attempts + 1
WHERE id = (
  SELECT id FROM jobs
  WHERE status IN ('queued', 'waiting_retry') AND run_at <= now()
  ORDER BY run_at
  FOR UPDATE SKIP LOCKED
  LIMIT 1
)
RETURNING id, type, payload;
"""


def claim_job(conn, worker_id):
    return conn.execute(CLAIM_SQL, (worker_id,)).fetchone()


def main():
    worker_id = sys.argv[1] if len(sys.argv) > 1 else "worker-1"
    with psycopg.connect(DB, autocommit=True) as conn:
        job = claim_job(conn, worker_id)
        print(worker_id, "claimed:", job)


if __name__ == "__main__":
    main()