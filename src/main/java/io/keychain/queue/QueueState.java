package io.keychain.queue;

import java.util.ArrayDeque;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

// All collections and counters below share this queue's monitor.
final class QueueState {
    record Message(long id, String payload, Priority priority, long enqueuedAt, Long expiresAt, long deliveries) {
        boolean expiredAt(long time) {
            return expiresAt != null && expiresAt <= time;
        }

        Message nextAttempt() {
            return new Message(id, payload, priority, enqueuedAt, expiresAt, deliveries + 1);
        }
    }

    private record Lease(Message message, String receipt, long leaseUntil) {}

    private final String name;
    private final long visibilityMs;
    private final int retryLimit;
    private final QueueClock clock;
    private final AtomicLong nextId;
    private final TreeSet<Message> ready = new TreeSet<>(
            Comparator.comparingInt((Message m) -> m.priority().rank).thenComparingLong(Message::id));
    // A second ordering of the same ready messages, only for those with a TTL.
    private final TreeSet<Message> byExpiry = new TreeSet<>(
            Comparator.comparingLong(Message::expiresAt).thenComparingLong(Message::id));
    private final LinkedHashMap<Long, Lease> inFlight = new LinkedHashMap<>();
    private final ArrayDeque<Message> deadLetters = new ArrayDeque<>();
    private final RollingRate enqueues = new RollingRate();
    private final RollingRate acknowledgements = new RollingRate();
    private long expired;

    QueueState(String name, long visibilityMs, int retryLimit, QueueClock clock, AtomicLong nextId) {
        this.name = name;
        this.visibilityMs = visibilityMs;
        this.retryLimit = retryLimit;
        this.clock = clock;
        this.nextId = nextId;
    }

    synchronized long enqueue(String payload, Priority priority, Long ttlMs) {
        long now = clock.elapsedMillis();
        Long expiresAt = ttlMs == null ? null : deadline(now, ttlMs);
        processExpiredMessagesAndLeases(now);

        // Assign IDs inside the lock so their order matches insertion order in this queue.
        long id = nextId.updateAndGet(Math::incrementExact);
        addReady(new Message(id, payload, priority, now, expiresAt, 0));
        enqueues.record(now);
        return id;
    }

    synchronized Optional<Delivery> dequeue() {
        long now = clock.elapsedMillis();
        long wallNow = clock.epochMillis();
        processExpiredMessagesAndLeases(now);
        if (ready.isEmpty()) return Optional.empty();

        Message head = ready.first();
        Message message = head.nextAttempt();
        String receipt = UUID.randomUUID().toString();
        long leaseUntil = deadline(now, visibilityMs);
        long estimatedEpochMs = deadline(wallNow, visibilityMs);
        var delivery = new Delivery(message.id(), message.payload(), message.priority(),
                message.deliveries(), receipt, estimatedEpochMs);
        removeReady(head);
        inFlight.put(message.id(), new Lease(message, receipt, leaseUntil));
        return Optional.of(delivery);
    }

    synchronized boolean acknowledge(long id, String receipt) {
        long now = clock.elapsedMillis();
        processExpiredMessagesAndLeases(now);

        // The cleanup removed timed-out leases. Soft TTL still permits a live lease to finish.
        Lease lease = inFlight.get(id);
        if (lease == null || !lease.receipt().equals(receipt)) return false;
        inFlight.remove(id);
        acknowledgements.record(now);
        return true;
    }

    private void addReady(Message message) {
        ready.add(message);
        if (message.expiresAt() != null) byExpiry.add(message);
    }

    private void removeReady(Message message) {
        ready.remove(message);
        if (message.expiresAt() != null) byExpiry.remove(message);
    }

    // The calling request does this work, even when the request is a metrics scrape.
    private void processExpiredMessagesAndLeases(long now) {
        var leases = inFlight.values().iterator();
        while (leases.hasNext()) {
            Lease lease = leases.next();
            // Fixed timeouts and monotonic claim times keep lease deadlines in insertion order.
            if (lease.leaseUntil() > now) break;

            leases.remove();
            Message message = lease.message();
            // Compare the actual deadlines. A late scrape must preserve an earlier final failure.
            if (message.expiredAt(lease.leaseUntil())) {
                expired++;
            } else if (message.deliveries() > retryLimit) {
                deadLetters.addLast(message);
            } else {
                addReady(message);
            }
        }

        // Also covers a retry whose remaining TTL elapsed while the queue was idle.
        while (!byExpiry.isEmpty()) {
            Message next = byExpiry.first();
            if (!next.expiredAt(now)) break;
            removeReady(next);
            expired++;
        }
    }

    synchronized QueueMetrics metrics() {
        long now = clock.elapsedMillis();
        processExpiredMessagesAndLeases(now);
        long high = 0, medium = 0, low = 0;
        long oldest = now;
        for (Message message : ready) {
            switch (message.priority()) {
                case HIGH -> high++;
                case MEDIUM -> medium++;
                case LOW -> low++;
            }
            oldest = Math.min(oldest, message.enqueuedAt());
        }
        return new QueueMetrics(name, high, medium, low, (now - oldest) / 1000.0,
                inFlight.size(), deadLetters.size(), expired, enqueues.perSecond(now),
                acknowledgements.perSecond(now));
    }

    synchronized List<Message> deadLetters() {
        processExpiredMessagesAndLeases(clock.elapsedMillis());
        return List.copyOf(deadLetters);
    }

    private static long deadline(long now, long duration) {
        // Keep Long.MAX_VALUE out of the deadline range even at zero elapsed milliseconds.
        if (duration <= 0 || now >= Long.MAX_VALUE - duration) {
            throw new IllegalArgumentException("Duration must be positive and fit in a timestamp");
        }
        return now + duration;
    }
}
