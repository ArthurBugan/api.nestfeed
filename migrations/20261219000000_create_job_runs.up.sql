CREATE TABLE IF NOT EXISTS job_runs (
  name TEXT PRIMARY KEY,
  last_started_at TIMESTAMPTZ,
  last_finished_at TIMESTAMPTZ,
  last_status TEXT,
  last_report JSONB
);
