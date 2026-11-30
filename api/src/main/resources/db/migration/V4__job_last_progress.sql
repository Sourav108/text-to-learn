-- When the job last made progress: set by the same UPDATE that moves it QUEUED → OUTLINING (pickup),
-- moves it to GENERATING, or counts a lesson result. NULL while the job is QUEUED. The stuck-job
-- guard (ttl.jobs.max-age) measures from COALESCE(last_progress_at, created_at).
ALTER TABLE jobs ADD COLUMN last_progress_at timestamptz;
