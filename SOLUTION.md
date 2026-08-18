\# Solution



\## What was broken in code



The webhook ingestion path had several reliability problems.



First, duplicate deliveries were checked with an application-level existence check before inserting the event. Two concurrent requests could both observe that the event did not exist and then both insert and update the call statistics. This caused duplicate records and inflated account counts.



Second, event insertion, call upsert, and account statistics updates were separate database operations. If one operation failed after the previous operations succeeded, the database could be left partially updated.



Third, recording processing was started in a background goroutine using the HTTP request context. Once the webhook request completed, that context could be cancelled, causing `MarkRecordingProcessed` to fail. The error was also not surfaced clearly in the logs.



Finally, recording goroutines were not tracked during application shutdown, so in-flight recording work could be lost during deployments.



\## Deduplication strategy



I used PostgreSQL as the source of truth for deduplication. `events.event\_id` now has a unique constraint, and insertion uses `ON CONFLICT (event\_id) DO NOTHING`. The insert reports whether a row was actually created, so only the first delivery continues to update the call and account statistics.



This is safer than an application-level `EventExists` check because the uniqueness guarantee and insert happen atomically inside PostgreSQL. Redis or an in-memory map could be used as an optimization, but neither should be the correctness boundary for at-least-once delivery.



Event insertion, call updates, and account statistics are also processed in a single database transaction so a failure rolls back the complete operation.



\## At 10,000 webhooks/sec



At that scale I would keep the HTTP layer lightweight and move durable processing behind a queue or streaming system. Webhooks would be validated and durably enqueued quickly, with multiple workers consuming events concurrently. PostgreSQL connection pools, indexes, batching, and partitioning would need to be sized and measured for the expected workload.



I would also make recording processing a separate asynchronous worker pipeline so slow recording operations cannot consume webhook request capacity. Redis could be used for caching or rate limiting, but PostgreSQL or the durable event-processing layer would remain responsible for correctness.
