-- NULL: a Session of its own. Else no event took it yet, and this is the generation of its pool.
ALTER TABLE sessions ADD COLUMN warm bigint, ADD COLUMN held boolean NOT NULL DEFAULT false;
ALTER TABLE items DROP CONSTRAINT items_kind_check,
    ADD CONSTRAINT items_kind_check CHECK (kind IN ('new', 'resume', 'warm'));
DROP INDEX items_session;
CREATE UNIQUE INDEX items_session ON items (session_ns, session_name) WHERE kind <> 'resume' AND session_name <> '';
