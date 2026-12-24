-- What an agent said when it asked for the end of its Session.
ALTER TABLE sessions ADD COLUMN message text NOT NULL DEFAULT '';
