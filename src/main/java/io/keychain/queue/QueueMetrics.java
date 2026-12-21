package io.keychain.queue;

record QueueMetrics(String queue, long high, long medium, long low, double oldestAgeSeconds,
                    long inFlight, long deadLettered, long expired, double enqueueRate, double ackRate) {}
