-- Existing installations: Postgres timestamptz has microseconds. A watermark
-- truncated to milliseconds is always older than the newest row it came from,
-- so `updated_at > watermark` re-read the boundary rows on every run.
-- MODIFY COLUMN to the same type is a no-op, so this stays idempotent.
ALTER TABLE meta.watermarks MODIFY COLUMN value DateTime64(6, 'UTC');
ALTER TABLE raw.zones MODIFY COLUMN updated_at DateTime64(6, 'UTC');
