package io.keychain.queue;

import java.util.List;
import java.util.function.Function;

final class MetricsFormatter {
    private MetricsFormatter() {}

    static String format(List<QueueMetrics> queues) {
        var text = new StringBuilder();
        text.append("# HELP queue_ready_messages Messages eligible for delivery by priority.\n")
            .append("# TYPE queue_ready_messages gauge\n");
        for (QueueMetrics q : queues) {
            ready(text, q.queue(), Priority.HIGH, q.high());
            ready(text, q.queue(), Priority.MEDIUM, q.medium());
            ready(text, q.queue(), Priority.LOW, q.low());
        }
        metric(text, queues, "queue_oldest_ready_age_seconds", "gauge",
                "Age of the oldest ready message, or zero.", QueueMetrics::oldestAgeSeconds);
        metric(text, queues, "queue_in_flight_messages", "gauge",
                "Active leases, including those past TTL.", QueueMetrics::inFlight);
        metric(text, queues, "queue_enqueued_per_second", "gauge",
                "New messages per second over 60 one-second buckets.", QueueMetrics::enqueueRate);
        metric(text, queues, "queue_acknowledged_per_second", "gauge",
                "Successful acknowledgements per second over 60 one-second buckets.", QueueMetrics::ackRate);
        metric(text, queues, "queue_dead_lettered_total", "counter",
                "Messages that exhausted their delivery budget.", QueueMetrics::deadLettered);
        metric(text, queues, "queue_expired_total", "counter",
                "Messages removed by TTL without an ACK.", QueueMetrics::expired);
        return text.toString();
    }

    private static void ready(StringBuilder text, String queue, Priority priority, long value) {
        text.append("queue_ready_messages{queue=\"").append(queue)
            .append("\",priority=\"").append(priority).append("\"} ").append(value).append('\n');
    }

    private static void metric(StringBuilder text, List<QueueMetrics> queues, String name, String type,
                               String help, Function<QueueMetrics, Number> value) {
        text.append("# HELP ").append(name).append(' ').append(help).append('\n');
        text.append("# TYPE ").append(name).append(' ').append(type).append('\n');
        for (QueueMetrics q : queues) {
            text.append(name).append("{queue=\"").append(q.queue()).append("\"} ")
                .append(value.apply(q)).append('\n');
        }
    }
}
