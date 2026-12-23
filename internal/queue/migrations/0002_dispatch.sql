-- run is the Session run that holds a claimed item, 0 until the run starts.
ALTER TABLE items ADD COLUMN run integer NOT NULL DEFAULT 0;
ALTER TABLE items ADD COLUMN finished_at timestamptz;
UPDATE items SET finished_at = now() WHERE state IN ('done', 'removed');

CREATE FUNCTION finished() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.finished_at = now();
    RETURN NEW;
END
$$;

CREATE TRIGGER finished BEFORE UPDATE OF state ON items FOR EACH ROW
    WHEN (NEW.state IN ('done', 'removed') AND OLD.state <> NEW.state) EXECUTE FUNCTION finished();

-- Why the wrapper refused a message for good.
ALTER TABLE messages ADD COLUMN reason text NOT NULL DEFAULT '';
-- How often claude dropped it: each delivery needs an id the wrapper has not seen.
ALTER TABLE messages ADD COLUMN attempts integer NOT NULL DEFAULT 0;

CREATE TRIGGER wake_message AFTER INSERT ON messages FOR EACH ROW EXECUTE FUNCTION wake();
