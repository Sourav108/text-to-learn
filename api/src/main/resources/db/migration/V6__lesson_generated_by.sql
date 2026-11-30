-- Milestone 3: which provider and model served each lesson, so failover is visible per lesson
-- (Gemini primary, Groq secondary). Set when the lesson becomes SUCCEEDED, from the call in the
-- lesson.completed usage whose output was accepted (the last call with outcome OK). NULL until
-- then, and for lessons stored before this column existed.
ALTER TABLE lessons
    ADD COLUMN generated_by_provider text,
    ADD COLUMN generated_by_model    text;
