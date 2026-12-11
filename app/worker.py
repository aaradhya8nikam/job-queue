import os
import sys
import threading
import time

import psycopg

DB = os.environ.get(
    "DATABASE_URL",
    "host=localhost port=5434 user=queue password=queue dbname=queue",
)

LEASE_SECONDS = 30
HEARTBEAT_SECONDS = 10

CLAIM_SQL = """
UPDATE jobs
SET status = 'running',
    worker_id = %s,
    lease_expires_at = now() + interval '1 second' * %s,
    attempts = attempts + 1
WHERE id = (
  SELECT id FROM jobs
  WHERE status IN ('queued', 'waiting_retry') AND run_at <= now()
  ORDER BY run_at
  FOR UPDATE SKIP LOCKED
  LIMIT 1
)
RETURNING id, type, payload, attempts;
"""

FINISH_SQL = """
UPDATE jobs
SET status = 'succeeded', lease_expires_at = NULL
WHERE id = %s AND worker_id = %s AND status = 'running'
"""

HEARTBEAT_SQL = """
UPDATE jobs
SET lease_expires_at = now() + interval '1 second' * %s
WHERE id = %s AND worker_id = %s AND status = 'running'
"""

FAIL_SQL = """
UPDATE jobs
SET status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'waiting_retry' END,
    run_at = now() + interval '5 seconds' * power(2, attempts),
    worker_id = NULL,
    lease_expires_at = NULL,
    last_error = %s
WHERE id = %s AND worker_id = %s AND status = 'running'
RETURNING status
"""

WORK_LEFT_SQL = """
SELECT EXISTS (
  SELECT 1 FROM jobs WHERE status IN ('queued', 'waiting_retry', 'running')
)
"""


def claim_job(conn, worker_id):
    return conn.execute(CLAIM_SQL, (worker_id, LEASE_SECONDS)).fetchone()


def heartbeat_loop(job_id, worker_id, stop, lost):
    with psycopg.connect(DB, autocommit=True) as conn:
        while not stop.wait(HEARTBEAT_SECONDS):
            cur = conn.execute(HEARTBEAT_SQL, (LEASE_SECONDS, job_id, worker_id))
            if cur.rowcount == 0:
                lost.set()
                return


def do_job(conn, worker_id, job):
    job_id, job_type, payload, attempts = job
    if job_type == "record":
        with conn.transaction():
            conn.execute(
                "INSERT INTO effects (job_id, msg) VALUES (%s, %s) "
                "ON CONFLICT (job_id) DO NOTHING",
                (job_id, payload.get("msg", "")),
            )
            cur = conn.execute(FINISH_SQL, (job_id, worker_id))
            if cur.rowcount == 0:
                raise psycopg.Rollback()
    elif job_type == "sleep":
        time.sleep(payload.get("seconds", 1))
        conn.execute(FINISH_SQL, (job_id, worker_id))
    elif job_type == "fail":
        if attempts <= payload.get("times", 1):
            raise RuntimeError("intentional failure on attempt " + str(attempts))
        conn.execute(FINISH_SQL, (job_id, worker_id))
    elif job_type == "count":
        with conn.transaction():
            conn.execute(
                "INSERT INTO counters (name, value) VALUES ('total', 1) "
                "ON CONFLICT (name) DO UPDATE SET value = counters.value + 1"
            )
            time.sleep(payload.get("pause", 0))
            cur = conn.execute(FINISH_SQL, (job_id, worker_id))
            if cur.rowcount == 0:
                raise psycopg.Rollback()
    else:
        raise ValueError("unknown job type: " + job_type)


def fail_job(conn, worker_id, job_id, error):
    row = conn.execute(FAIL_SQL, (error, job_id, worker_id)).fetchone()
    if row is not None:
        print(worker_id, "job", job_id, "failed ->", row[0], "|", error)


def run_job(conn, worker_id, job):
    job_id = job[0]
    stop = threading.Event()
    lost = threading.Event()
    beat = threading.Thread(
        target=heartbeat_loop, args=(job_id, worker_id, stop, lost), daemon=True
    )
    beat.start()
    try:
        do_job(conn, worker_id, job)
    except Exception as e:
        fail_job(conn, worker_id, job_id, str(e))
    finally:
        stop.set()
        beat.join()
    if lost.is_set():
        print(worker_id, "LOST the lease on job", job_id)


def main():
    worker_id = sys.argv[1] if len(sys.argv) > 1 else "worker-1"
    with psycopg.connect(DB, autocommit=True) as conn:
        while True:
            job = claim_job(conn, worker_id)
            if job is None:
                if conn.execute(WORK_LEFT_SQL).fetchone()[0]:
                    time.sleep(1)
                    continue
                print(worker_id, "found no jobs, stopping")
                break
            print(worker_id, "claimed job", job[0], job[1], "attempt", job[3])
            run_job(conn, worker_id, job)


if __name__ == "__main__":
    main()