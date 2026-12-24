-- One row per Session object. An ended one takes no message; its row, blanked items and
-- messages stay for the ids they hold until the retention is over.
CREATE TABLE sessions (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    ns text NOT NULL,
    name text NOT NULL,
    uid text NOT NULL DEFAULT '',        -- empty until the object was seen
    pool text NOT NULL DEFAULT '',
    key text NOT NULL DEFAULT '',
    trigger jsonb,                       -- NULL: from before this release
    log uuid,                            -- the entry of what started it
    ended_at timestamptz,
    reason text NOT NULL DEFAULT '',
    forgotten boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX sessions_alive ON sessions (ns, name) WHERE ended_at IS NULL;
CREATE UNIQUE INDEX sessions_key ON sessions (ns, pool, key) WHERE ended_at IS NULL AND key <> '';
CREATE INDEX sessions_name ON sessions (ns, name, created_at);
CREATE INDEX sessions_uid ON sessions (uid);

ALTER TABLE items ADD COLUMN session uuid REFERENCES sessions ON DELETE CASCADE;
ALTER TABLE messages ADD COLUMN session uuid REFERENCES sessions ON DELETE CASCADE,
    ADD COLUMN trigger jsonb, ADD COLUMN log uuid;

-- The ids a pool took, whatever session they went to.
CREATE TABLE pool_ids (
    ns text, pool text, id text,
    session uuid REFERENCES sessions ON DELETE CASCADE,  -- NULL: a missed run
    item uuid REFERENCES items ON DELETE CASCADE,
    message uuid REFERENCES messages ON DELETE CASCADE,
    log uuid,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (ns, pool, id)
);
-- A deleted row cascades: without these each delete reads the whole table.
CREATE INDEX items_session_fk ON items (session);
CREATE INDEX messages_session_fk ON messages (session);
CREATE INDEX pool_ids_session_fk ON pool_ids (session);
CREATE INDEX pool_ids_item_fk ON pool_ids (item);
CREATE INDEX pool_ids_message_fk ON pool_ids (message);

CREATE TABLE triggers (
    id uuid PRIMARY KEY,
    kind text NOT NULL, name text NOT NULL, ref text NOT NULL, sender text NOT NULL,
    at timestamptz NOT NULL,
    ns text NOT NULL, pool text NOT NULL,
    outcome text NOT NULL, reason text NOT NULL DEFAULT '',
    session text NOT NULL DEFAULT '', session_uid text NOT NULL DEFAULT '', run integer NOT NULL DEFAULT 0,
    headers jsonb, body bytea,           -- webhook only
    erase_at timestamptz NOT NULL
);
CREATE INDEX triggers_order ON triggers (at, id);
CREATE INDEX triggers_erase ON triggers (erase_at);

ALTER TABLE history ADD COLUMN trigger jsonb, ADD COLUMN message text NOT NULL DEFAULT '';

-- What is there now: a living Session for every waiting event and for every name,
INSERT INTO sessions (id, ns, name, pool)
    SELECT id, pool_ns, 'session-' || id, pool_name FROM items WHERE state = 'queued' AND session_name = '';
INSERT INTO sessions (ns, name, pool)
    SELECT session_ns, session_name, max(pool_name) FROM (
        SELECT session_ns, session_name, pool_name FROM items WHERE session_name <> ''
        UNION ALL SELECT session_ns, session_name, '' FROM messages) n
    GROUP BY session_ns, session_name;
UPDATE sessions s SET uid = coalesce((SELECT session_uid FROM runs r
    WHERE r.session_ns = s.ns AND r.session_name = s.name ORDER BY run DESC LIMIT 1), '');
-- and a forgotten one for every item that was blanked before.
INSERT INTO sessions (id, ns, name, pool, ended_at, forgotten)
    SELECT id, pool_ns, 'session-' || id, pool_name, coalesce(finished_at, now()), true
    FROM items WHERE session_name = '' AND state IN ('done', 'removed');

UPDATE items i SET session = s.id FROM sessions s WHERE i.session_name = '' AND s.id = i.id;
UPDATE items i SET session = s.id FROM sessions s
    WHERE i.session_name <> '' AND s.ns = i.session_ns AND s.name = i.session_name AND s.ended_at IS NULL;
UPDATE messages m SET session = s.id FROM sessions s
    WHERE s.ns = m.session_ns AND s.name = m.session_name AND s.ended_at IS NULL;
INSERT INTO pool_ids (ns, pool, id, session, item, created_at)
    SELECT pool_ns, pool_name, dedup_id, session, id, created_at FROM items WHERE dedup_id <> '';

DROP INDEX items_event;
DROP INDEX messages_dedup;
CREATE UNIQUE INDEX messages_dedup ON messages (session, dedup_id) WHERE dedup_id <> '';
