# Design decisions

**Each retained message has one state when the lock is released.** It is ready, leased or dead-lettered. Ready messages with a TTL have two orderings of the same object. They still count as one message. The service releases the lock before the consumer processes the payload.

The [interactive walkthrough](../README.md#interactive-walkthrough) pairs the diagrams below with request examples. Try **Retry and stale ACK** to see why the message ID alone cannot authorize an acknowledgement.

## What lives in memory

![QueueService publishes QueueState objects. Each holds ready work, leases, retained dead letters and rate counters.](queue-model.png)

[QueueService](../src/main/java/io/keychain/queue/QueueService.java) validates requests and finds the named queue. A concurrent map lets two creators race safely. Only one `putIfAbsent` publishes its fully initialized object. The other returns a conflict. A queue cannot be deleted or replaced through this API, so all callers for one name synchronize on the same object.

[QueueState](../src/main/java/io/keychain/queue/QueueState.java) owns the collections. Its nested records hold immutable values. The HTTP response contains a separate immutable [Delivery](../src/main/java/io/keychain/queue/Delivery.java).

| Collection | What it holds | Why |
| --- | --- | --- |
| `TreeSet<Message> ready` | All ready messages | Order by priority rank, then original ID. This preserves FIFO within a priority, including on retry. |
| `TreeSet<Message> byExpiry` | References to ready messages with a TTL | Order by elapsed deadline, then ID. The ID keeps messages with equal deadlines distinct. |
| `LinkedHashMap<Long, Lease> inFlight` | One current attempt per leased ID | Look up ACKs by ID and visit leases in claim order. Reading an entry leaves its position unchanged. |
| `ArrayDeque<Message>` | Retained dead letters | Append the failed payload once, with its delivery count. An immutable snapshot supports inspection in tests. There is no public replay endpoint. |

A shared `AtomicLong` gives positive, process-wide IDs across different queue locks. Allocate the ID inside the destination lock so ordering agrees with insertion, even if an earlier caller was delayed. A retry retains its original ID, enqueue time, priority and expiry. It increments the delivery count only when claimed again. A separate state flag or failure counter could disagree with those facts.

## How two consumers compete

![A claims an order and B waits. C can claim a payment independently. B then finds no ready order and A acknowledges later.](queue-locks.png)

Read the sequence from the top. In this example, orders has one message. The narrow bars show time inside each queue lock. The HTTP request threads acquire the locks on the workers’ behalf.

1. A enters the synchronized dequeue method, reads elapsed time and processes due deadlines.
2. B requests the same queue. If A is still inside the method, B waits. A request for payments can progress on its own monitor.
3. A selects the first ready message, prepares the delivery, removes it from both applicable sets and records its lease. Exiting releases the monitor. B sees the completed transition, even while A is processing the job. B gets 204 if no other message is ready. If #43 has arrived, B can claim it.
4. A sends an ACK in a new request. Under the lock, the service resolves timeouts first and then compares the receipt. A valid ACK removes the lease and records one success. An expired or incorrect receipt cannot remove the current lease.

FIFO orders eligible messages. It gives waiting threads no acquisition or completion guarantee. Two simultaneous claims can finish their HTTP responses in a different order. Never hold a queue lock during network calls, business work or response formatting. A scrape takes one snapshot per queue, so different queues may reflect slightly different times.

**The invariant in tests** is accepted = ready + in flight + acknowledged + expired + retained dead letters, for a single queue since startup. The mixed-load test freezes time within one rate bucket. It derives counts from the rates and checks the identity during concurrent operations. It also compares every accepted ID and payload with the corresponding acknowledged delivery.

## Deciding what happens at timeout

The request that enters the queue next calls `processExpiredMessagesAndLeases(now)`. This can be an enqueue, dequeue, ACK or metrics scrape. Each operation samples elapsed time once inside the lock. An ACK that waits for the lock is evaluated when it enters. An idle queue can retain an old lease in memory, but the service will resolve it before acting on that queue. There is no scheduled scan and no worker heartbeat.

**Which leases are due?** A queue has one fixed visibility timeout. Adding the same duration to successive elapsed readings preserves their order, including ties. Cleanup removes timed-out leases from the front and stops at the first live lease. An ACK can remove a lease from anywhere. A retry gets a new entry at the end when claimed.

| Condition in evaluation order | Decision |
| --- | --- |
| Lease deadline is in the future | Keep the lease. A matching ACK may still succeed after TTL. |
| Lease has ended and TTL was at or before its deadline | Expire once. No retry or dead letter. |
| Lease ended before TTL or TTL is absent, and deliveries exceed the retry limit | Retain the failed message in the DLQ. |
| Otherwise | Return the message to ready with its original expiry and ID. |
| Ready work has reached TTL by the time of the request | Expire it before selecting work, including a retry whose opportunity has passed. |

A retry limit of 2 permits deliveries 1, 2 and 3. After the first timeout there is one failed attempt. While ready, the stored count remains 1. The next claim sets it to 2. Empty polls, rejected ACKs and repeated scrapes cannot consume attempts. A successful claim counts even when its response is lost.

**Why the order of deadlines matters.** Suppose TTL is at second 10 and cleanup first runs at second 40. A final lease ending at 8 means the message had exhausted its retries while it was live, so retain a dead letter. With retries left at 8, the window from 8 to 10 was missed and the message expires. A lease ending at 10 or later expires without a retry or dead letter. A valid ACK at 20 would have succeeded if the lease lasted until 32. TTL always starts at enqueue.

## How the queue measures time

[`QueueClock`](../src/main/java/io/keychain/queue/QueueClock.java) answers two questions.

- **Has the lease ended?** Subtract the service’s initial `System.nanoTime()` reading from the current reading, then convert the difference to milliseconds. The queue uses this single timeline for leases, TTL, ready age and rolling rates. At the exact deadline the lease has ended.
- **What time should the client expect?** Dequeue adds the visibility timeout to the current Unix time and returns that estimate as `leaseUntilMs`. The server stores the elapsed deadline with the receipt. An ACK uses only that deadline and the current receipt.

![A takes #42 at zero seconds. Two seconds later the wall clock moves back five seconds and B takes #43. At second 30 the queue requeues #42, stops at live #43 and rejects A’s receipt.](lease-scan.png)

A and B see estimates of 10:00:30 and 10:00:27. Internally, the leases end at seconds 30 and 32. At second 30, A’s ACK triggers cleanup and returns 409. B still has two seconds. The [rollback test](../src/test/java/io/keychain/queue/QueueServiceTest.java) moves the two clocks independently to reproduce this case without sleeping.

**Why separate them?** If wall time controlled both values, a five-second rollback could give A five extra seconds. Scanning every lease would find deadlines out of order but would still give A that extra time. Elapsed time keeps deadlines ordered with no fallback scan. Variable timeouts or lease extensions would require restoring deadline order, for example with a separate index.

**Restart boundary.** Java’s [elapsed time source](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/lang/System.html#nanoTime%28%29) has a JVM-specific origin. These values belong to this running service. A persistent version would store absolute deadlines against a shared time source, so downtime also counts toward TTL.

## Why ready work has two orderings

At second 7, HIGH #42 expires at 100, MEDIUM #44 at 22 and LOW #43 at 6. The expiry set puts #43 first even though it ranks last for delivery. Remove #43 from both sets, count one expiry and stop at #44. The priority set now selects #42.

![Expiry removes LOW #43 before a worker claims HIGH #42. Both updates use the same queue lock.](ready-expiry.png)

`addReady` handles enqueues and retries. `removeReady` handles claims and expiry. Both helpers touch `byExpiry` only for a message with a TTL. Removing it on claim lets a live lease finish even if TTL passes. A retry uses the original deadline, so it cannot extend the message's lifetime.

## Alternatives and cost

| Choice | Alternative considered | Trade-off |
| --- | --- | --- |
| Java 21, Spring MVC, Maven Wrapper | JDK HTTP server with manual routing | MVC handles JSON binding, status codes and response negotiation. It costs dependencies and startup time. The queue itself uses only JDK classes. |
| One synchronized monitor per queue | A global lock, separate collection locks or a blocking heap | A global lock serializes independent queues. A concurrent heap alone cannot move work into a second collection atomically. One monitor keeps the transition easy to audit. Empty calls return immediately after checking, so we need no blocking take. |
| Two ordered sets for ready work | One priority heap, two heaps or three FIFO deques | One heap hides expired low-priority work. Two heaps find both heads, but Java's `PriorityQueue.remove(Object)` still searches linearly. Deques complicate retry ordering. Trees cost extra references and logarithmic updates. |
| Insertion-ordered leases | Plain hash map or a separate deadline tree | A plain map requires a full scan. A second tree would support arbitrary lease extensions at the cost of another index. Fixed visibility and elapsed time make claim order sufficient. |
| Request-driven cleanup | Background sweeper | No timer thread or shutdown logic. Requests still have to respect exact deadlines between sweeps. Idle queues retain work longer, and a burst of expiries can delay the next caller. |
| Receipt per delivery | ACK by message ID alone | Without a new receipt, an ACK from a stalled worker could remove a newer delivery. The client must return one extra value. |
| In-memory state | Embedded persistence, a snapshot or a local log | A database adds transaction and recovery code. Snapshots lose updates after the last save. A log needs flushing, replay and compaction. Local storage alone still leaves host loss unresolved. |

A monitor gives exclusion and visibility. It offers no rollback. The service validates requests before mutating work and prepares a claim’s receipt, deadline and response before removing the ready message. The controller declares JSON output for enqueue and dequeue so unsupported response formats fail before a mutation. A lost response after a successful mutation remains ambiguous.

### Performance and metrics

For R ready messages, each insertion, claim or ready expiry costs O(log R). Checking the earliest TTL takes O(log T) for T entries with a TTL and constant time when that set is empty. Lease lookup is O(1) on average. With k due leases, cleanup inspects at most k + 1 leases, including the first live entry if present. Each eligible retry also incurs a tree insertion. A burst of deadlines can still tie up the queue lock. Strict priority can starve LOW.

The oldest ready message can be a LOW buried behind a HIGH. A scrape traverses all ready entries for the minimum enqueue time and priority counts. [RollingRate](../src/main/java/io/keychain/queue/RollingRate.java) uses 60 reusable second slots per rate. Each slot stores its second and count. Only ages 0 through 59 contribute to the sum divided by 60. Retries never count as producer enqueues. The buckets use elapsed seconds, so a wall-clock correction leaves the window unchanged. Dead letters are retained for the lifetime of the queue, so their count is cumulative. Adding replay would require a separate cumulative counter.

## Scaling and recovery

The current service is deliberately single-process. Two independent maps would give clients different answers for the same queue. A second API instance can help only if it can reach the authoritative state. Restart logging identifies a new empty process. Neither logging nor a graceful drain can recover the sole copy after a crash.

For a production deployment, route requests to stateless API instances backed by a replicated transactional store. Partition by queue name. In each transaction, lock the queue record, take the store time, process deadlines, and commit the ordered change and receipt together. Keep the sequence and absolute expiry and lease timestamps in the store. Return success only once the required replicas durably commit. A hot queue still serializes its claims. Skipping a locked highest-priority message can violate strict ordering.

- **An API node dies before commit.** The store rolls back incomplete changes. Remove the node from routing and let another instance serve the same queue.
- **A node dies after commit but before responding.** A claimed message stays leased until timeout. An ACK that committed stays removed. Store producer idempotency keys and recent ACK outcomes in the same transaction to make retries safe. Consumer side effects still need a stable business key.
- **Storage loses a leader.** Promote a confirmed up-to-date replica and fence the old leader so it cannot accept writes. If safe promotion or required replication is unavailable, stop accepting writes. This trades availability and commit latency for durability.

See Java’s [monitor rules](https://docs.oracle.com/javase/specs/jls/se21/html/jls-17.html#jls-17.1), [TreeSet](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/util/TreeSet.html), [LinkedHashMap](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/util/LinkedHashMap.html) and [PriorityQueue](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/util/PriorityQueue.html), plus examples of [synchronous replication](https://www.postgresql.org/docs/current/warm-standby.html#SYNCHRONOUS-REPLICATION) and [failover](https://www.postgresql.org/docs/current/warm-standby-failover.html).
