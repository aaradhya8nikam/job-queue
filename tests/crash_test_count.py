import os
import random
import subprocess
import sys
import time

import psycopg

DB = os.environ.get(
    "DATABASE_URL",
    "host=localhost port=5434 user=queue password=queue dbname=queue",
)
JOBS = 100
WORKERS = 4
KILL_EVERY = 0.5


def start(script, *args):
    return subprocess.Popen(
        [sys.executable, script, *args],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def main():
    with psycopg.connect(DB, autocommit=True) as conn:
        conn.execute("TRUNCATE jobs, effects, counters RESTART IDENTITY")
        conn.execute(
            "INSERT INTO jobs (type, payload) "
            "SELECT 'count', jsonb_build_object('pause', 0.2) "
            "FROM generate_series(1, %s)",
            (JOBS,),
        )

        reaper = start("app/reaper.py")
        workers = {i: start("app/worker.py", f"w{i}") for i in range(WORKERS)}
        kills = 0
        next_id = WORKERS

        while True:
            time.sleep(KILL_EVERY)
            open_jobs = conn.execute(
                "SELECT count(*) FROM jobs "
                "WHERE status IN ('queued', 'waiting_retry', 'running')"
            ).fetchone()[0]
            if open_jobs == 0:
                break
            victim = random.choice(list(workers))
            workers[victim].kill()
            workers[victim].wait()
            kills += 1
            del workers[victim]
            workers[next_id] = start("app/worker.py", f"w{next_id}")
            next_id += 1
            print("killed a worker; open jobs left:", open_jobs, flush=True)

        for p in workers.values():
            p.kill()
        reaper.kill()

        by_status = dict(
            conn.execute("SELECT status, count(*) FROM jobs GROUP BY status").fetchall()
        )
        counter = conn.execute(
            "SELECT coalesce(max(value), 0) FROM counters"
        ).fetchone()[0]
        max_attempts = conn.execute("SELECT max(attempts) FROM jobs").fetchone()[0]

    succeeded = by_status.get("succeeded", 0)
    print("kills:", kills)
    print("jobs by status:", by_status)
    print("counter:", counter, "succeeded:", succeeded, "max attempts:", max_attempts)
    ok = sum(by_status.values()) == JOBS and counter == succeeded
    print("INVARIANT HOLDS" if ok else "INVARIANT VIOLATED")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()