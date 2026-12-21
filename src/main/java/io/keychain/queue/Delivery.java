package io.keychain.queue;

record Delivery(long messageId, String payload, Priority priority, long deliveryNumber,
                String receipt, long leaseUntilMs) {}
