package io.keychain.queue;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
final class QueueController {
    record CreateQueue(String name, Long visibilityTimeoutMs, Integer retryLimit) {}
    record Message(String payload, Priority priority, Long ttlMs) {}
    record MessageId(long messageId) {}
    record Ack(String receipt) {}

    private final QueueService service;

    QueueController(QueueService service) {
        this.service = service;
    }

    @PostMapping("/queues")
    @ResponseStatus(HttpStatus.CREATED)
    void create(@RequestBody CreateQueue request) {
        if (request.visibilityTimeoutMs() == null || request.retryLimit() == null) {
            throw new IllegalArgumentException("visibilityTimeoutMs and retryLimit are required");
        }
        service.create(request.name(), request.visibilityTimeoutMs(), request.retryLimit());
    }

    @PostMapping(value = "/queues/{name}/messages", produces = "application/json")
    @ResponseStatus(HttpStatus.CREATED)
    MessageId enqueue(@PathVariable String name, @RequestBody Message message) {
        return new MessageId(service.enqueue(name, message.payload(), message.priority(), message.ttlMs()));
    }

    @PostMapping(value = "/queues/{name}/dequeue", produces = "application/json")
    ResponseEntity<Delivery> dequeue(@PathVariable String name) {
        return service.dequeue(name).map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.noContent().build());
    }

    @PostMapping("/queues/{name}/messages/{id}/ack")
    ResponseEntity<?> acknowledge(@PathVariable String name, @PathVariable long id, @RequestBody Ack ack) {
        if (!service.acknowledge(name, id, ack.receipt())) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(new ApiErrors.Error("No matching active delivery"));
        }
        return ResponseEntity.noContent().build();
    }

    @GetMapping(value = "/metrics", produces = "text/plain;version=0.0.4;charset=utf-8")
    String metrics() {
        return MetricsFormatter.format(service.metrics());
    }
}
