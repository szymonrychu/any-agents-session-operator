-- The messages of the rooms; who got one is in triggers, kind chat, ref the id.
CREATE TABLE chat_messages (
    id uuid PRIMARY KEY,
    ns text NOT NULL, chat text NOT NULL,
    at timestamptz NOT NULL,
    session text NOT NULL, session_uid text NOT NULL, run integer NOT NULL, pool text NOT NULL,
    text text NOT NULL,
    erase_at timestamptz NOT NULL
);
CREATE INDEX chat_messages_order ON chat_messages (ns, chat, at, id);
CREATE INDEX chat_messages_erase ON chat_messages (erase_at);
CREATE INDEX triggers_chat ON triggers (ref) WHERE kind = 'chat';
