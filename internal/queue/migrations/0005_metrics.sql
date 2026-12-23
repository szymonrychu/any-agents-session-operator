-- The counters of the business metrics, and how far each run is counted into them.
CREATE TABLE counters (
    name text,
    labels text[],
    value double precision NOT NULL,
    PRIMARY KEY (name, labels)
);

CREATE TABLE runs (
    session_uid text,
    run integer,
    session_ns text NOT NULL,
    session_name text NOT NULL,
    pool text NOT NULL,
    agent text NOT NULL,
    seq bigint NOT NULL DEFAULT 0,
    state jsonb NOT NULL DEFAULT '{}',
    open_since timestamptz,
    ended text NOT NULL DEFAULT '',
    PRIMARY KEY (session_uid, run)
);
