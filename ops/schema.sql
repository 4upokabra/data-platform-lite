-- The operational database the data team does not own: a zone directory that
-- the operations team edits. updated_at is maintained by a trigger, so the
-- incremental load can rely on it.
CREATE TABLE IF NOT EXISTS zones (
    location_id  integer PRIMARY KEY,
    borough      text        NOT NULL,
    zone         text        NOT NULL,
    service_zone text        NOT NULL,
    updated_at   timestamptz NOT NULL DEFAULT now()
);
-- the incremental extraction reads by updated_at
CREATE INDEX IF NOT EXISTS zones_updated_at_idx ON zones (updated_at);

CREATE OR REPLACE FUNCTION touch_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END
$$ LANGUAGE plpgsql;

CREATE OR REPLACE TRIGGER zones_touch BEFORE UPDATE ON zones
    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();
