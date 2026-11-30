-- Milestone 3: DLQ replay bookkeeping. One row per dead-lettered record that
-- POST /admin/dlq/replay re-published (through the outbox, in the same transaction), so a
-- record is replayed at most once however often the endpoint is called. (topic, partition,
-- offset) identifies a record only while its topic exists: if a DLQ topic is ever deleted and
-- recreated, its offsets restart and its rows here must be deleted too.
CREATE TABLE dlq_replays (
    dlq_topic      text        NOT NULL,
    dlq_partition  int         NOT NULL,
    dlq_offset     bigint      NOT NULL,
    source_topic   text        NOT NULL,
    job_id         uuid,
    replayed_by    text        NOT NULL,    -- the admin's token subject
    replayed_at    timestamptz NOT NULL DEFAULT now(),
    outbox_id      bigint      NOT NULL,    -- the re-published message (outbox rows are pruned later)
    PRIMARY KEY (dlq_topic, dlq_partition, dlq_offset)
);
