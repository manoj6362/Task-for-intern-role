# Solution

The service had several independent correctness problems. It checked for an
existing event and then inserted it in separate statements, so concurrent
redeliveries could both pass the check. `events.event_id` also had only a
non-unique index. The three writes for an accepted webhook were not wrapped in
a transaction, allowing an event, call, and aggregate to disagree after a
failure. The in-memory statistics cache wrote its map without a mutex, and it
started empty after every deployment despite Postgres holding the durable
totals. Finally, recording work inherited the HTTP request context, silently
discarded errors, and had no restart recovery.

I added a unique constraint on `event_id` and use `INSERT ... ON CONFLICT DO
NOTHING` as the idempotency decision inside one Postgres transaction. Only the
request that inserted the event updates the call, aggregate, and in-memory
cache. This lets Postgres provide a durable, cross-process correctness boundary;
a Redis lock or short-lived Redis idempotency key could expire, be evicted, or
leave a split-brain decision during an outage. Redis remains available for a
future work queue, but is not required for correctness.

The cache is now synchronized and hydrated from `account_stats` at startup.
Recording work uses a process-owned context, logs failures, and retries all
unprocessed recordings on startup, so an interrupted deployment leaves durable
work to resume. At 10,000 webhooks/sec I would use a transactional outbox and
durable worker fleet for recordings, batch cache warm-up/updates or replace the
process-local read model with Redis, partition the event table, and add queue
backpressure, observability, and load testing.
