-- Supports the scheduled cleanup of expired Idempotency-Keys (older than ttl.idempotency.ttl).
CREATE INDEX idempotency_keys_created_at ON idempotency_keys (created_at);
