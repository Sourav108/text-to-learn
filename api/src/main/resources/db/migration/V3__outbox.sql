-- Milestone 2: transactional outbox. Rows are written in the same transaction as the state
-- change they announce; the relay (outbox/OutboxRelay) publishes them to Kafka and sets
-- published_at. payload is the full event envelope (contracts/events/envelope.schema.json).
CREATE TABLE outbox (
    id            bigserial   PRIMARY KEY,
    -- Dots only, never underscores (see deploy/kafka/topics.txt).
    topic         text        NOT NULL CHECK (topic ~ '^[a-z0-9]+(\.[a-z0-9-]+)*$'),
    msg_key       text        NOT NULL,
    payload       jsonb       NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    headers       jsonb       NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(headers) = 'object'),
    created_at    timestamptz NOT NULL DEFAULT now(),
    published_at  timestamptz
);
-- The relay's queue: unpublished rows in id order.
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
-- The retention cleanup: published rows by age.
CREATE INDEX outbox_published_at ON outbox (published_at) WHERE published_at IS NOT NULL;
