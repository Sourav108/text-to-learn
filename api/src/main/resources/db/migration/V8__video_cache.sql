-- Milestone 6 part B: YouTube results, one search per distinct module videoQuery (PLAN.md, Data Model).
-- Written only by the API, after a course.outlined has been applied. A row exists only for a search
-- that succeeded (an empty result list included): quota exhaustion and errors write nothing, so the
-- module shows a YouTube search link instead and nothing wrong is cached.
CREATE TABLE video_cache (
    query_norm  text        PRIMARY KEY,   -- VideoQueries.normalize(modules.video_query)
    results     jsonb       NOT NULL,      -- [{videoId, title, channelTitle, thumbnailUrl}]
    fetched_at  timestamptz NOT NULL DEFAULT now()
);
