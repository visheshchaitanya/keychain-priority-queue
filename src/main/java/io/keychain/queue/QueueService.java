package io.keychain.queue;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

final class QueueService {
    private static final long MAX_VISIBILITY_MS = Duration.ofDays(365).toMillis();

    static class NotFound extends RuntimeException {}
    static class AlreadyExists extends RuntimeException {}

    private final ConcurrentHashMap<String, QueueState> queues = new ConcurrentHashMap<>();
    private final AtomicLong nextId = new AtomicLong();
    private final QueueClock clock;

    QueueService(QueueClock clock) {
        this.clock = clock;
    }

    void create(String name, long visibilityMs, int retryLimit) {
        if (name == null || !name.matches("[a-zA-Z0-9_-][a-zA-Z0-9._-]{0,63}") || retryLimit < 0) {
            throw new IllegalArgumentException("Invalid queue name or retry limit");
        }
        if (visibilityMs <= 0 || visibilityMs > MAX_VISIBILITY_MS) {
            throw new IllegalArgumentException("Visibility timeout must be positive and at most 365 days");
        }
        var queue = new QueueState(name, visibilityMs, retryLimit, clock, nextId);
        if (queues.putIfAbsent(name, queue) != null) throw new AlreadyExists();
    }

    QueueState getQueue(String name) {
        QueueState queue = queues.get(name);
        if (queue == null) throw new NotFound();
        return queue;
    }

    long enqueue(String name, String payload, Priority priority, Long ttlMs) {
        if (payload == null || priority == null) {
            throw new IllegalArgumentException("Payload and priority are required");
        }
        return getQueue(name).enqueue(payload, priority, ttlMs);
    }

    Optional<Delivery> dequeue(String name) {
        return getQueue(name).dequeue();
    }

    boolean acknowledge(String name, long id, String receipt) {
        if (receipt == null || receipt.isBlank() || id <= 0) {
            throw new IllegalArgumentException("A positive ID and a receipt are required");
        }
        return getQueue(name).acknowledge(id, receipt);
    }

    QueueMetrics metrics(String name) {
        return getQueue(name).metrics();
    }

    List<QueueMetrics> metrics() {
        // Snapshot one queue at a time. A scrape never holds two queue locks.
        return queues.keySet().stream().sorted().map(this::metrics).toList();
    }
}
