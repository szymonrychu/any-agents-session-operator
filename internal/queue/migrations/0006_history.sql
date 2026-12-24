-- One row per finished run that can still be read, or whose events are still to be erased.
CREATE TABLE history (
    session_uid text,
    run integer,
    namespace text NOT NULL,
    session text NOT NULL,
    agent text NOT NULL,
    pool text NOT NULL,
    labels jsonb NOT NULL,
    prompt text NOT NULL,
    reason text NOT NULL,
    started_at timestamptz NOT NULL,
    ended_at timestamptz NOT NULL,
    erase_at timestamptz NOT NULL,
    PRIMARY KEY (session_uid, run)
);
CREATE INDEX history_order ON history (ended_at, session_uid, run);
