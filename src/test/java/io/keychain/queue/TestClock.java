package io.keychain.queue;

import java.util.concurrent.atomic.AtomicReference;

final class TestClock extends QueueClock {
    private volatile long elapsed;
    private volatile long epochOffset = 1_800_000_000_000L;
    private final AtomicReference<Runnable> nextRead = new AtomicReference<>();

    void onNextRead(Runnable action) { nextRead.set(action); }

    @Override long elapsedMillis() {
        Runnable action = nextRead.getAndSet(null);
        if (action != null) action.run();
        return elapsed;
    }

    @Override long epochMillis() {
        return epochOffset + elapsed;
    }

    void advance(long deltaMs) {
        if (deltaMs < 0) throw new IllegalArgumentException("Elapsed time cannot go backwards");
        elapsed += deltaMs;
    }

    void shiftWallTime(long deltaMs) {
        epochOffset += deltaMs;
    }
}
