-- The regular lane is called next.
ALTER TABLE messages DROP CONSTRAINT messages_lane_check;
UPDATE messages SET lane = 'next' WHERE lane = 'regular';
ALTER TABLE messages ADD CONSTRAINT messages_lane_check CHECK (lane IN ('next', 'interrupt'));
