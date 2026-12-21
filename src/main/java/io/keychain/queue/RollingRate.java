package io.keychain.queue;

// One slot per second, reused every minute. The owning queue holds the lock.
final class RollingRate {
    private static final int WINDOW = 60;
    private final long[] seconds = new long[WINDOW];
    private final long[] counts = new long[WINDOW];

    void record(long nowMs) {
        long second = Math.floorDiv(nowMs, 1000);
        int slot = Math.floorMod(second, WINDOW);
        if (seconds[slot] != second) {
            seconds[slot] = second;
            counts[slot] = 0;
        }
        counts[slot]++;
    }

    double perSecond(long nowMs) {
        long current = Math.floorDiv(nowMs, 1000);
        long total = 0;
        for (int i = 0; i < WINDOW; i++) {
            long age = current - seconds[i];
            if (age >= 0 && age < WINDOW) total += counts[i];
        }
        return (double) total / WINDOW;
    }
}
