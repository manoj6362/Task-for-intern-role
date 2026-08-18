# Solution - Reliable and Idempotent Webhook Ingestion

## Summary

I traced the production symptoms back to four independent reliability gaps in
the ingestion flow. The final design makes one webhook delivery atomic,
idempotent, safe under concurrent retries, and recoverable after a restart.
The API contract is unchanged.

## What was broken and why

| Production symptom | Root cause / loophole |
| --- | --- |
| Duplicate calls and inflated account totals | The service first queried whether an `event_id` existed and inserted it later. Two simultaneous deliveries could both see "not found" and both update the totals. The database index on `event_id` was not unique, so it could not prevent this race. |
| Event, call, and statistics could disagree | Saving the event, upserting the call, and incrementing the aggregate were three separate database operations. If one failed after an earlier one had succeeded, the system was left partially updated. |
| Incorrect or unstable stats endpoint | The in-memory cache updated a Go map without a write lock, which is unsafe during concurrent webhook requests. It also started empty on every deployment even though Postgres contained the correct durable totals. |
| Recordings remained unprocessed with no useful diagnosis | Recording work used the HTTP request context. Once the response was sent, that context could be cancelled and the background update could fail. Errors were discarded, and work interrupted by a deployment was not resumed. |

## What I changed

1. **Made `event_id` the durable idempotency key.** I added a unique database
   constraint and use `INSERT ... ON CONFLICT DO NOTHING`. Postgres now makes
   the single authoritative decision about whether a delivery is new.

2. **Made ingestion atomic.** For a new event, inserting the event, upserting
   the call, and updating `account_stats` happen in one Postgres transaction.
   Either all three changes commit, or none of them do. Duplicate deliveries
   return success without changing any state.

3. **Made cached statistics safe and restart-correct.** Cache reads and writes
   are synchronized with a mutex. At startup, the cache is rebuilt from the
   durable `account_stats` table before the HTTP server begins serving traffic.

4. **Made recording processing recoverable.** Background recording work uses a
   process-owned context rather than the request context, logs failures, and
   resumes every unprocessed recording when the service starts. An interrupted
   deployment therefore leaves durable work that can be picked up again.

5. **Added targeted tests.** The test suite now exercises concurrent duplicate
   webhook deliveries, confirms that totals are updated once, verifies recording
   completion after the HTTP response, and checks concurrent cache updates.

## Why this deduplication approach

I chose a Postgres unique constraint plus a transaction because the database is
already the source of truth for events and aggregates. It remains correct across
multiple service instances, retries, restarts, and Redis outages. A Redis lock
or a short-lived Redis idempotency key would add expiry, eviction, and recovery
edge cases while still requiring Postgres to persist the final result.

## What I would change at 10,000 webhooks/second

I would keep the database idempotency boundary, but move recording work to a
transactional outbox and a separate durable worker fleet. I would partition the
event table, batch writes where appropriate, use Redis or a dedicated read model
for high-volume statistics reads, and add queue backpressure, dead-letter
handling, metrics, tracing, and load tests. Authentication and webhook
signature verification would be added before exposing the endpoint publicly.
