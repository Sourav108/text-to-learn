-- Milestone 4: cost controls.

-- One row per POST /courses that was decided (idempotent replays are not rows): what it led to.
-- The source of the per-user daily generation quota and of the dedupe hit rate.
--   GENERATED     a new course and job
--   RETRIED       a FAILED course restarted with a new job (costs a generation like GENERATED)
--   DEDUPLICATED  joined an existing course (ready or in flight): no LLM calls
CREATE TABLE course_requests (
    id          bigserial   PRIMARY KEY,
    user_id     uuid        NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    course_id   uuid        NOT NULL REFERENCES courses (id) ON DELETE CASCADE,
    job_id      uuid        NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,  -- the job generated or joined
    outcome     text        NOT NULL CHECK (outcome IN ('GENERATED', 'RETRIED', 'DEDUPLICATED')),
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX course_requests_user_created ON course_requests (user_id, created_at);
CREATE INDEX course_requests_created ON course_requests (created_at);

-- Every LLM call the workers report in course.outlined and lesson.completed usage, written by the
-- API. (event_id, seq) makes a redelivered event a no-op while a redelivered *task* (a new event)
-- is counted: it really made those calls. est_cost_usd is an ESTIMATE from the configured price
-- table (ttl.cost.prices) at the time the row was written, not billing data; NULL when no price
-- matched. Free-tier calls are not billed at all; the estimate is what they would cost at paid
-- list prices.
CREATE TABLE llm_calls (
    id                 bigserial   PRIMARY KEY,
    event_id           uuid        NOT NULL,
    seq                int         NOT NULL CHECK (seq >= 0),       -- position in usage.calls
    job_id             uuid        NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    course_id          uuid        NOT NULL REFERENCES courses (id) ON DELETE CASCADE,
    lesson_id          uuid        REFERENCES lessons (id) ON DELETE SET NULL,
    purpose            text        NOT NULL CHECK (purpose IN ('OUTLINE', 'LESSON', 'REPAIR')),
    provider           text        NOT NULL,
    model              text        NOT NULL,
    prompt_tokens      int         NOT NULL CHECK (prompt_tokens >= 0),
    completion_tokens  int         NOT NULL CHECK (completion_tokens >= 0),
    latency_ms         int         NOT NULL CHECK (latency_ms >= 0),
    outcome            text        NOT NULL,
    est_cost_usd       numeric(14, 8),
    created_at         timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT llm_calls_event_seq UNIQUE (event_id, seq)
);
CREATE INDEX llm_calls_created ON llm_calls (created_at);
CREATE INDEX llm_calls_job ON llm_calls (job_id);
CREATE INDEX llm_calls_course ON llm_calls (course_id);
