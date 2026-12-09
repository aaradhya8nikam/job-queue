import os

import psycopg
from fastapi import FastAPI, HTTPException
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from pydantic import BaseModel

DB = os.environ.get(
    "DATABASE_URL",
    "host=localhost port=5434 user=queue password=queue dbname=queue",
)

app = FastAPI()


class JobIn(BaseModel):
    type: str
    payload: dict = {}
    idempotency_key: str | None = None


INSERT_SQL = """
INSERT INTO jobs (type, payload, idempotency_key)
VALUES (%s, %s, %s)
ON CONFLICT (idempotency_key) DO NOTHING
RETURNING id
"""


@app.post("/jobs", status_code=202)
def submit_job(job: JobIn):
    with psycopg.connect(DB, autocommit=True) as conn:
        row = conn.execute(
            INSERT_SQL, (job.type, Jsonb(job.payload), job.idempotency_key)
        ).fetchone()
        created = row is not None
        if row is None:
            row = conn.execute(
                "SELECT id FROM jobs WHERE idempotency_key = %s",
                (job.idempotency_key,),
            ).fetchone()
    return {"id": row[0], "created": created}


@app.get("/jobs/{job_id}")
def get_job(job_id: int):
    with psycopg.connect(DB, autocommit=True, row_factory=dict_row) as conn:
        row = conn.execute(
            "SELECT id, type, status, attempts, max_attempts, last_error, run_at "
            "FROM jobs WHERE id = %s",
            (job_id,),
        ).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="job not found")
    return row