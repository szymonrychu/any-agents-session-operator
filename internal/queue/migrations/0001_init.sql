CREATE SEQUENCE item_rank;

CREATE TABLE items (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    kind text NOT NULL CHECK (kind IN ('new', 'resume')),
    state text NOT NULL DEFAULT 'queued' CHECK (state IN ('queued', 'claimed', 'done', 'removed')),
    pool_ns text NOT NULL,
    pool_name text NOT NULL,
    session_ns text NOT NULL DEFAULT '',
    session_name text NOT NULL DEFAULT '',
    dedup_id text NOT NULL DEFAULT '',
    prompt text NOT NULL DEFAULT '' CONSTRAINT too_large CHECK (octet_length(prompt) <= 262144),
    labels jsonb,
    priority bigint NOT NULL DEFAULT 0,
    sort_priority bigint NOT NULL DEFAULT 0,
    rank numeric NOT NULL DEFAULT nextval('item_rank'),
    created_at timestamptz NOT NULL DEFAULT now(),
    claimed_at timestamptz
);

CREATE UNIQUE INDEX items_event ON items (pool_ns, pool_name, dedup_id) WHERE dedup_id <> '';
CREATE UNIQUE INDEX items_session ON items (session_ns, session_name) WHERE kind = 'new' AND session_name <> '';
CREATE UNIQUE INDEX items_resume ON items (session_ns, session_name) WHERE kind = 'resume' AND state IN ('queued', 'claimed');
CREATE UNIQUE INDEX items_claimed ON items (session_ns, session_name) WHERE state = 'claimed';
CREATE INDEX items_order ON items ((kind = 'new'), (-sort_priority), rank) WHERE state = 'queued';
CREATE INDEX items_pool ON items (pool_ns, pool_name) WHERE state IN ('queued', 'claimed');
CREATE INDEX items_by_session ON items (session_ns, session_name);
CREATE INDEX items_rank ON items (rank);

CREATE TABLE messages (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    seq bigserial,
    session_ns text NOT NULL,
    session_name text NOT NULL,
    dedup_id text NOT NULL DEFAULT '',
    text text NOT NULL CONSTRAINT too_large CHECK (octet_length(text) <= 262144),
    lane text NOT NULL CHECK (lane IN ('regular', 'interrupt')),
    state text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'delivered')),
    turn_id text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX messages_dedup ON messages (session_ns, session_name, dedup_id) WHERE dedup_id <> '';
CREATE INDEX messages_session ON messages (session_ns, session_name, seq);

-- The channel is the schema name.
CREATE FUNCTION wake() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify(TG_TABLE_SCHEMA, '');
    RETURN NULL;
END
$$;

CREATE TRIGGER wake_insert AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION wake();
CREATE TRIGGER wake_release AFTER UPDATE OF state ON items FOR EACH ROW
    WHEN (OLD.state = 'claimed') EXECUTE FUNCTION wake();
CREATE TRIGGER wake_delete AFTER DELETE ON items FOR EACH ROW
    WHEN (OLD.state = 'claimed') EXECUTE FUNCTION wake();
