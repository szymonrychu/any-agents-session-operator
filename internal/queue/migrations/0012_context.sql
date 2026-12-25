-- How full the agents of a finished run were, and when a run ended: its gauges stay a moment.
-- Both may be NULL, which is what a copy of the version before writes.
ALTER TABLE history ADD COLUMN context jsonb;
ALTER TABLE runs ADD COLUMN ended_at timestamptz;
