import os
import time

import psycopg

DB = os.environ.get(
    "DATABASE_URL",
    "host=localhost port=5434 user=queue password=queue dbname=queue",
)

REAP_SQL = """
UPDATE jobs
SET status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'waiting_retry' END,
    run_at = now() + interval '5 seconds' * power(2, attempts),
    worker_id = NULL,
    lease_expires_at = NULL,
    last_error = 'lease expired'
WHERE status = 'running' AND lease_expires_at < now()
RETURNING id, status, attempts
"""


def main():
    with psycopg.connect(DB, autocommit=True) as conn:
        while True:
            for job_id, status, attempts in conn.execute(REAP_SQL).fetchall():
                print("reaped job", job_id, "->", status, "after attempt", attempts)
            time.sleep(5)


if __name__ == "__main__":
    main()