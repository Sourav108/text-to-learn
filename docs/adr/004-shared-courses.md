# ADR 004: One shared course per normalised topic, with per-user enrollments

**Status:** Accepted (built in M1 part A) · **Date:** 2026-12-01

## Context

A course costs 10–31 LLM calls against a free quota of roughly 30 courses a day. Popular topics will be asked for many times, often in slightly different wording ("Kafka basics", "  kafka BASICS! "). Generating per user would spend the quota on duplicates; caching by exact string would miss the variants. Two users asking at the same moment must not both start a generation.

## Decision

- A course belongs to no one. It is identified by `(topic_hash, prompt_version)`, with `topic_hash = sha256(topic_norm)`. Normalisation is lexical: NFKC, lowercase, apostrophes removed, sentence punctuation to spaces, whitespace collapsed, trailing dots removed. Symbols that change meaning (`+ # . - / &`) are kept, so "C++", "C#" and "C" stay distinct.
- A **unique constraint** on that pair decides, with `INSERT ... ON CONFLICT DO NOTHING`, whether a request generates or joins. No separate in-flight lock: concurrent identical requests are resolved by the database.
- Each user gets an **enrollment** pointing at the shared course (`deduplicated`, `via_job_id`). A user who joins mid-generation follows the same job's SSE stream.
- A FAILED course is not a dead end: the next request for it resets it to GENERATING with a new job and repoints every enrollment at that job.
- `prompt_version` is part of the key, so a new prompt generates fresh courses instead of serving old ones.

## Consequences

- Repeat topics cost nothing. In the load test, six wording variants per topic always collapsed to one course: 50 courses for 50 topics.
- The hit rate depends on the topic mix, not on the system: with a fixed topic list it tends to 1 − topics/requests. It is reported, but not as a headline.
- Lexical only: "Intro to Python" and "Python basics" are two courses.
- Shared state complicates per-user actions. Cancelling a job others wait on removes only that user's enrollment, and per-user cost attribution counts calls against the user whose request generated, not those who joined.
