-- sent_run is the Session run a message was last sent to. A slash command leaves no marker in
-- the transcript, so no later run may be given one that may have arrived.
ALTER TABLE messages ADD COLUMN sent_run integer NOT NULL DEFAULT 0;
ALTER TABLE messages DROP CONSTRAINT messages_state_check;
ALTER TABLE messages ADD CONSTRAINT messages_state_check CHECK (state IN ('pending', 'delivered', 'unconfirmed'));
-- reason says why the operator removed an item.
ALTER TABLE items ADD COLUMN reason text NOT NULL DEFAULT '';
