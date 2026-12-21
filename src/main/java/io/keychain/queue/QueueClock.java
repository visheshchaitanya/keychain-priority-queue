package io.keychain.queue;

import java.util.concurrent.TimeUnit;

class QueueClock {
    private final long originNanos = System.nanoTime();

    // A common timeline for all durations in this running service.
    long elapsedMillis() {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - originNanos);
    }

    // Only for the Unix timestamp reported to clients.
    long epochMillis() {
        return System.currentTimeMillis();
    }
}
