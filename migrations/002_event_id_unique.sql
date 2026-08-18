-- event_id is stable across provider redeliveries and is our idempotency key.
ALTER TABLE events ADD CONSTRAINT events_event_id_key UNIQUE (event_id);
