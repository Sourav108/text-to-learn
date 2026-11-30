-- When the job last made progress: set by the same UPDATE that counts a lesson result, so it can
-- never drift from done_lessons/failed_lessons. NULL until the first lesson result. The stuck-job
-- guard (ttl.jobs.max-age) measures from COALESCE(last_progress_at, created_at).
ALTER TABLE jobs ADD COLUMN last_progress_at timestamptz;
