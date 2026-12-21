package io.keychain.queue;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.*;
import java.util.function.IntFunction;

import org.junit.jupiter.api.*;

import static io.keychain.queue.Priority.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class ConcurrencyTest {
    private final TestClock clock = new TestClock();
    private final QueueService service = new QueueService(clock);

    @BeforeEach void start() {
        service.create("jobs", 1_000, 1);
    }

    private <T> List<T> race(int count, IntFunction<T> action) throws Exception {
        CyclicBarrier start = new CyclicBarrier(count);
        try (var executor = Executors.newFixedThreadPool(count)) {
            var futures = new ArrayList<Future<T>>();
            for (int i = 0; i < count; i++) {
                int index = i;
                futures.add(executor.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    return action.apply(index);
                }));
            }
            var results = new ArrayList<T>();
            for (var f : futures) results.add(f.get(15, TimeUnit.SECONDS));
            return results;
        }
    }

    @Test void pausedOrdersRequestDoesNotBlockPayments() throws Exception {
        service.create("payments", 1_000, 1);
        long payment = service.enqueue("payments", "pay", HIGH, null);
        var entered = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        clock.onNextRead(() -> {
            entered.countDown();
            assertTrue(assertDoesNotThrow(() -> resume.await(10, TimeUnit.SECONDS)));
        });
        try (var pool = Executors.newFixedThreadPool(2)) {
            var orders = pool.submit(() -> service.dequeue("jobs"));
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                var other = pool.submit(() -> service.dequeue("payments"));
                assertEquals(payment, other.get(2, TimeUnit.SECONDS).orElseThrow().messageId());
            } finally {
                resume.countDown();
            }
            assertTrue(orders.get(5, TimeUnit.SECONDS).isEmpty());
        }
    }

    @Test void oneClaimAndOneSuccessfulAck() throws Exception {
        long id = service.enqueue("jobs", "one", HIGH, null);
        List<Delivery> deliveries = race(12, i -> service.dequeue("jobs")).stream()
                .flatMap(Optional::stream).toList();
        assertEquals(1, deliveries.size());
        assertEquals(id, deliveries.getFirst().messageId());
        String receipt = deliveries.getFirst().receipt();
        var results = race(12, i -> service.acknowledge("jobs", id, receipt));
        assertEquals(1, results.stream().filter(Boolean::booleanValue).count());
        assertEquals(1.0 / 60, service.metrics("jobs").ackRate());
    }

    @Test void lateAckCannotWinAgainstRedeliveryAtDeadline() throws Exception {
        long id = service.enqueue("jobs", "one", HIGH, null);
        Delivery old = service.dequeue("jobs").orElseThrow();
        clock.advance(1_000);
        var results = race(2, i -> i == 0
                ? service.acknowledge("jobs", id, old.receipt())
                : service.dequeue("jobs").orElseThrow().deliveryNumber() == 2);
        assertEquals(List.of(false, true), results);
        assertEquals(1, service.metrics("jobs").inFlight());
    }

    @Test void manyProducersAndConsumersConserveEveryId() throws Exception {
        int pairs = 4, each = 50;
        var accepted = new ConcurrentHashMap<Long, String>();
        var completed = new ConcurrentHashMap<Long, String>();
        // One permit signals a completed enqueue so consumers never need a polling sleep.
        var available = new Semaphore(0);
        race(2 * pairs + 1, i -> {
            if (i == 2 * pairs) {
                for (int j = 0; j < each; j++) {
                    QueueMetrics m = service.metrics("jobs");
                    // All operations fall in one second of this fixed clock.
                    long acceptedCount = Math.round(m.enqueueRate() * 60);
                    long ackCount = Math.round(m.ackRate() * 60);
                    assertEquals(acceptedCount, m.high() + m.medium() + m.low() + m.inFlight() + ackCount);
                }
                return true;
            }
            for (int j = 0; j < each; j++) {
                if (i < pairs) {
                    String payload = i + "-" + j;
                    long id = service.enqueue("jobs", payload, Priority.values()[j % 3], null);
                    assertNull(accepted.putIfAbsent(id, payload));
                    available.release();
                } else {
                    boolean signalled = assertDoesNotThrow(() -> available.tryAcquire(5, TimeUnit.SECONDS));
                    assertTrue(signalled, "producer stalled");
                    Delivery d = service.dequeue("jobs").orElseThrow();
                    assertEquals(1, d.deliveryNumber());
                    assertTrue(service.acknowledge("jobs", d.messageId(), d.receipt()));
                    assertNull(completed.putIfAbsent(d.messageId(), d.payload()));
                }
            }
            return true;
        });
        assertEquals(pairs * each, accepted.size());
        assertEquals(accepted, completed);
        assertTrue(service.dequeue("jobs").isEmpty());
        assertEquals(0, service.metrics("jobs").inFlight());
    }

    @Test void concurrentScrapesExpireAllTiedDeadlinesButLeaveTheLiveLeaseAlone() throws Exception {
        service.enqueue("jobs", "leased", HIGH, 500L);
        Delivery lease = service.dequeue("jobs").orElseThrow();
        long keep = service.enqueue("jobs", "no TTL", HIGH, null);
        service.enqueue("jobs", "first", LOW, 500L);
        clock.advance(200);
        service.enqueue("jobs", "second", LOW, 300L);

        clock.advance(300);
        for (var snapshot : race(6, i -> service.metrics("jobs"))) {
            assertEquals(2, snapshot.expired());
            assertEquals(0, snapshot.low());
            assertEquals(1, snapshot.high());
            assertEquals(1, snapshot.inFlight());
        }
        assertTrue(service.acknowledge("jobs", lease.messageId(), lease.receipt()));
        assertEquals(keep, service.dequeue("jobs").orElseThrow().messageId());
        assertTrue(service.dequeue("jobs").isEmpty());
    }

    @Test void simultaneousTimeoutsDoNotDoubleCountOrEvictDeadLetters() throws Exception {
        service.create("burst", 200, 0);
        for (int i = 0; i < 250; i++) {
            service.enqueue("burst", "failed-" + i, LOW, null);
            service.dequeue("burst").orElseThrow();
        }
        clock.advance(200);
        for (var snapshot : race(6, i -> service.metrics("burst"))) {
            assertEquals(250, snapshot.deadLettered());
            assertEquals(0, snapshot.inFlight());
        }
        var retained = service.getQueue("burst").deadLetters();
        assertEquals(250, retained.size());
        assertEquals(250, retained.stream().map(m -> m.payload()).distinct().count());
    }

    @Test void onlyOneCreatorCanPublishAQueue() throws Exception {
        var created = race(10, i -> {
            try {
                service.create("same-name", 250, 1);
                return true;
            } catch (QueueService.AlreadyExists duplicate) {
                return false;
            }
        });
        assertEquals(1, created.stream().filter(Boolean::booleanValue).count());
        long id = service.enqueue("same-name", "works", HIGH, null);
        assertEquals(id, service.dequeue("same-name").orElseThrow().messageId());
    }

    @Test void clockIsSampledInsideTheQueueLockBeforeValidatingAnAck() {
        long id = service.enqueue("jobs", "work", HIGH, null);
        var lease = service.dequeue("jobs").orElseThrow();
        var jobs = service.getQueue("jobs");
        clock.onNextRead(() -> {
            assertTrue(Thread.holdsLock(jobs));
            clock.advance(1_000);
        });
        assertFalse(service.acknowledge("jobs", id, lease.receipt()));
        assertEquals(2, service.dequeue("jobs").orElseThrow().deliveryNumber());
    }

    @Test void concurrentQueueOperationsAllocateUniqueIds() throws Exception {
        service.create("other", 1_000, 1);
        var ids = race(12, i -> service.enqueue(i % 2 == 0 ? "jobs" : "other", "job", HIGH, null));
        assertEquals(12, Set.copyOf(ids).size());
        assertEquals(6, service.metrics("jobs").high());
        assertEquals(6, service.metrics("other").high());
    }
}
