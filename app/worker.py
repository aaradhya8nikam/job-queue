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
RETURNING id, type, payload;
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
    job_id, job_type, payload = job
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
    else:
        print(worker_id, "unknown job type:", job_type)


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
                print(worker_id, "found no jobs, stopping")
                break
            print(worker_id, "claimed job", job[0], job[1])
            run_job(conn, worker_id, job)
            print(worker_id, "finished job", job[0])


if __name__ == "__main__":
    main()