CREATE TABLE jobs (
  id         bigserial PRIMARY KEY,
  type       text NOT NULL,
  payload    jsonb NOT NULL DEFAULT '{}',
  status     text NOT NULL DEFAULT 'queued',
  run_at     timestamptz NOT NULL DEFAULT now(),
  attempts         int         NOT NULL DEFAULT 0,
  worker_id        text,
  lease_expires_at timestamptz,
  idempotency_key text UNIQUE,
    max_attempts    int NOT NULL DEFAULT 5,
  last_error      text,
  idempotency_key text UNIQUE,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE effects (
  id         bigserial PRIMARY KEY,
  job_id     bigint NOT NULL UNIQUE REFERENCES jobs(id),
  msg        text,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE counters (
  name  text PRIMARY KEY,
  value bigint NOT NULL DEFAULT 0
);