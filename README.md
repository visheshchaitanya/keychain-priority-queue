# Keychain priority queue

A Java 21 HTTP service for named, in-memory priority queues. Producers enqueue strings. Consumers claim work under a visibility timeout, process it outside the service and acknowledge a particular delivery. Each queue has its own lock, retry limit and dead-letter collection.

**Data lives in one JVM.** A consumer can crash and its work can be retried. Restarting the queue service loses every queue and message. Read [durability and node failure](#durability-and-node-failure) before relying on a successful enqueue.

The [design notes](docs/design.md) explain the Java collections, locking, alternatives and cost of checking deadlines.

### Interactive walkthrough

Watch the [HTTP flow](#one-complete-delivery) and [message lifecycle](#delivery-rules). For a play/pause button on each GIF, set **Autoplay animated images** to **Disabled** in [GitHub accessibility settings](https://github.com/settings/accessibility). This preference applies across GitHub.

With a local checkout, open `docs/index.html` to follow message #42 through five delivery scenarios and explore six Archify diagrams. The walkthrough uses sample requests. To exercise the service, run the [curl example](#one-complete-delivery) or [concurrent demo](#concurrent-demo).

## Run it

Use JDK 21. The Maven Wrapper downloads Maven and dependencies on the first build. There are no other services to start.

```sh
./mvnw clean verify
java -jar target/keychain-queue-1.0.0.jar
```

On Windows use `mvnw.cmd`. The service listens on `127.0.0.1:8080`. Append `--server.port=8081` to change the port. Each start logs a fresh instance identifier and a warning about volatile storage.

### One complete delivery

![A producer creates orders and enqueues #42. A worker claims it, sends its receipt and gets 204. A metrics scrape then sees zero ready and in flight.](docs/flows/http-preview.gif)

Run this in a second terminal with curl and Python 3. The example extracts both values from the actual claim. It uses a new queue for each run.

```sh
api=http://127.0.0.1:8080
name="orders-$(date +%s)"
queue="$api/queues/$name"
curl -fsS -H 'Content-Type: application/json' -d \
  "{\"name\":\"$name\",\"visibilityTimeoutMs\":30000,\"retryLimit\":2}" "$api/queues"
curl -fsS -H 'Content-Type: application/json' -d \
  '{"payload":"pack order 42","priority":"HIGH","ttlMs":10000}' "$queue/messages"
delivery=$(curl -fsS -X POST "$queue/dequeue")
printf '\n%s\n' "$delivery"
id=$(echo "$delivery" | python3 -c 'import json,sys; print(json.load(sys.stdin)["messageId"])')
receipt=$(echo "$delivery" | python3 -c 'import json,sys; print(json.load(sys.stdin)["receipt"])')
curl -i -H 'Content-Type: application/json' -d "{\"receipt\":\"$receipt\"}" "$queue/messages/$id/ack"
curl -fsS "$api/metrics" | grep "$name"
```

Expect a delivery with `deliveryNumber` 1, HTTP **204** for the ACK and zero ready and in-flight messages. Repeat the ACK to see **409**. To exercise soft TTL, pause for 12 seconds **after** claiming and then ACK before the 30-second lease ends.

When dequeue returns 204, wait briefly before polling again. Add jitter for multiple workers. An empty poll still checks deadlines under that queue’s lock.

### Concurrent demo

```sh
python3 scripts/demo.py
python3 scripts/demo.py --scrape
```

Python 3.9+ with the standard library is enough. Use `--port` for a different port. Each run creates fresh queues for warmup and measurement. The demo fails on unexpected status, changed payload, redelivery, mismatched IDs or leftover work. The second command also scrapes metrics about every 100 ms.

## Delivery rules

![A claim moves ready work into flight. An ACK removes it. A timeout can lead to retry, expiry or a dead letter.](docs/flows/lifecycle.gif)

- **Priority applies when claiming.** HIGH precedes MEDIUM, then LOW. Ties use the original enqueue ID, including after a retry. A later HIGH can overtake a waiting LOW. It cannot take work away from a worker.
- **A lease belongs to one delivery.** The queue creator picks the visibility timeout. Each claim gives the worker a fresh receipt and a full lease. A late ACK from an earlier attempt cannot delete a newer delivery.
- **An unacknowledged lease triggers retry at timeout.** A rejected ACK alone changes nothing about a live lease. A retry limit of 2 permits three deliveries in total. The final timeout moves the message to the queue’s dead-letter state (DLQ) if it occurs before TTL, or if TTL is absent.
- **Soft TTL limits when work can start.** TTL runs once from enqueue. A worker that claimed in time can ACK until just before the lease deadline, even after TTL. Once TTL has passed, the service allows no new claim. If the lease ends at or after TTL without a valid ACK, the message expires with no retry or DLQ entry.

For example, enqueue at second 0 with a 10-second TTL and claim at second 2 with a 30-second lease. An ACK at second 20 succeeds. At second 32 it is too late. Without the ACK, the message expires. If the last allowed lease had instead ended at second 8, the message would remain in the DLQ even if the next request arrived at second 40.

### If a worker crashes

Suppose A claims #42 at second 0 with a 30-second lease. A crashes at second 5. The service has no direct signal that A stopped. The receipt becomes invalid at second 30. If the next call is a dequeue at second 35, its request thread does the following under the queue lock.

1. Remove the expired lease and evaluate TTL and the retry limit.
2. Return eligible #42 to the ready set with its original priority and ID. Restore its original deadline in the expiry set if it has a TTL.
3. Choose the highest-priority ready message. If that is #42, return delivery 2 with a new receipt and a full lease.

An enqueue, ACK or metrics scrape can also be the first call to clean up. There is no background timer. A scrape can return #42 to ready without spending another attempt. See the [deadline cases](docs/design.md#deciding-what-happens-at-timeout).

**How cleanup avoids a full scan.** Two `TreeSet`s order the same ready messages by delivery priority and by expiry. Only messages with a TTL appear in the second set. A `LinkedHashMap` keeps leases in claim order and supports ACK lookup by ID. The queue adds a fixed timeout to each elapsed claim time, so cleanup can stop at the first live lease. The [illustrated example](docs/design.md#why-ready-work-has-two-orderings) shows how an expired LOW message is removed before a HIGH message is claimed.

## HTTP contract

Send one JSON object with `Content-Type: application/json` for requests with a body. Durations are positive integer milliseconds. Visibility is capped at 365 days. Deadlines must fit below `Long.MAX_VALUE` milliseconds.

**How to read `leaseUntilMs`.** A claim returns an estimated Unix timestamp in milliseconds. The server uses elapsed time from `System.nanoTime()` to enforce the lease and TTL. A wall-clock correction can change the displayed estimate on a later claim without changing either lease. ACK promptly and treat a 409 as a rejected receipt. See [the two-worker example](docs/design.md#how-the-queue-measures-time).

| Method and path | Input | Success |
| --- | --- | --- |
| `POST /queues` | `name`, `visibilityTimeoutMs`, `retryLimit` | 201, empty body |
| `POST /queues/{name}/messages` | String `payload`, `priority`, optional `ttlMs` | 201 with `{"messageId":42}` |
| `POST /queues/{name}/dequeue` | Empty body | 200 with `messageId`, `payload`, `priority`, `deliveryNumber`, `receipt`, `leaseUntilMs`, or 204 when empty |
| `POST /queues/{name}/messages/{id}/ack` | `{"receipt":"<value from dequeue>"}` | 204, lease removed |
| `GET /metrics` | None | 200, Prometheus text |

Queue names match `[a-zA-Z0-9_-][a-zA-Z0-9._-]{0,63}`. Queue settings are fixed at creation. `retryLimit` is a nonnegative integer. The three priorities are uppercase. Omit `ttlMs` or send `null` for no expiry. An empty string is a valid payload.

Invalid input returns **400**, an unknown queue **404** and duplicate creation or an ACK without a matching active delivery **409**. Missing receipt fields are malformed requests. Requesting an unsupported response format on enqueue or dequeue returns **406** before work changes. A client that loses an HTTP response cannot assume the operation failed.

## Metrics

Every series has a `queue` label. Ready counts also have a `priority` label, including zeros. A scrape resolves due deadlines before reading each queue.

| Metric | Meaning |
| --- | --- |
| `queue_ready_messages` | Eligible messages by priority |
| `queue_oldest_ready_age_seconds` | Time since the oldest ready enqueue, zero when empty |
| `queue_in_flight_messages` | Live leases, including those past TTL |
| `queue_enqueued_per_second` | New enqueues over 60 one-second buckets divided by 60 |
| `queue_acknowledged_per_second` | Successful ACKs over the same window divided by 60 |
| `queue_dead_lettered_total` | Cumulative messages that exhausted their delivery budget |
| `queue_expired_total` | Cumulative messages removed due to TTL |

## Durability and node failure

**What 201 means.** The message has been accepted into this running process. Eligible work can be delivered at least once while the service stays alive, consumers keep polling and higher priorities do not starve it. TTL can expire before any claim. A final failed delivery goes to the in-memory dead-letter queue (DLQ) if its lease ended before TTL. Expiry and dead-letter transitions are counted. There is no silent eviction policy or automatic replay.

**If a consumer fails**, its lease eventually ends. A consumer may have performed an external action before crashing, so a retry can duplicate that action. Use an idempotent consumer keyed by a stable business identifier. A producer retry after a lost response can also enqueue a duplicate.

**If the service instance fails**, the only copy of queue definitions, ready work, leases, DLQ and metrics disappears. A new process starts empty. Old queue names return 404 until recreated. Numeric IDs can repeat across restarts, but fresh receipts protect new claims from stale ACKs. Monitor the startup identifier and process restarts externally. An alert signals possible loss. It cannot list or recover missing messages. A producer with an independent record can recreate queues and replay work with deduplication. Another server with its own empty map cannot recover the data.

**Production design.** Run stateless API instances over a synchronously replicated transactional store. Serialize changes per queue and commit to the required replicas before returning success. Route around a failed API instance. Surviving instances see the committed messages, receipts and lease deadlines. A lost claim response leaves work leased until timeout. If the storage leader fails, block the old leader from writing and promote a confirmed current replica. Pause writes when safe failover is uncertain. [Scaling and recovery](docs/design.md#scaling-and-recovery) covers partitioning and safe retries.

## How to verify the service

Run `./mvnw clean verify`. For the contention tests alone, use `./mvnw -Dtest=ConcurrencyTest test`.

| Suite | What it proves |
| --- | --- |
| [QueueServiceTest](src/test/java/io/keychain/queue/QueueServiceTest.java) | An injected clock moves wall time independently of elapsed time. Tests cover jumps in both directions, exact TTL and lease boundaries, scrape recovery, priority and FIFO on retry, retained dead letters, rates and an empty restart. |
| [ConcurrencyTest](src/test/java/io/keychain/queue/ConcurrencyTest.java) | Barriers race creation, claims, ACKs, redelivery and scrapes. A latch holds one queue while a different queue completes. Mixed traffic reconciles every ID with its payload. Competing scrapes count equal deadlines once, preserve a live lease and retain all 250 simultaneous dead letters. |
| [QueueHttpTest](src/test/java/io/keychain/queue/QueueHttpTest.java) | A real server on a random port with a fixed test clock checks the exact Unix lease estimate, JSON types, Unicode payloads, status codes, queue isolation, response negotiation and Prometheus output. |

### Local HTTP measurements

Each demo invocation warmed up with 50 jobs. Four producers then sent 250 messages each, and four consumers claimed and acknowledged them. Each thread reused its connection. Priorities rotated, each distinct payload was 256 ASCII bytes and no TTL was set. The nearest-rank p95 covers 1,000 complete enqueue responses and 1,000 nonempty dequeue responses per run. These percentiles exclude ACKs and empty polls.

| Loopback run | Enqueue p95 | Dequeue p95 | Distinct IDs acknowledged | Errors |
| --- | ---: | ---: | ---: | ---: |
| Without scrapes | 1.24 ms | 0.94 ms | 1,000 | 0 |
| One scraper, 3 requests | 1.28 ms | 0.89 ms | 1,000 | 0 |

Measured on an Apple M5 Pro, macOS 26.4.1 and JDK 21.0.11. The second run reused the warmed JVM. These are short local checks. The regional p95 target of under 100 ms still needs sustained testing across hosts, queue depths and expiry bursts.

## Limits and next steps

Strict priority can starve LOW. Metrics still traverse ready messages. A burst of due deadlines can delay other requests on the same queue. Idle queues retain expired objects until touched. Unbounded payloads and dead letters can exhaust memory. For a production deployment, add explicit capacity limits with rejection before acceptance, DLQ retention and replay, authentication, durable storage and sustained load tests.
