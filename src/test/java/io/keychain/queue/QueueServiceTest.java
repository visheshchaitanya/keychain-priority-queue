package io.keychain.queue;

import java.time.Duration;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static io.keychain.queue.Priority.*;
import static org.junit.jupiter.api.Assertions.*;

class QueueServiceTest {
    private final TestClock clock = new TestClock();
    private QueueService queue = new QueueService(clock);

    @BeforeEach void start() {
        queue.create("jobs", 30_000, 2);
    }

    private Delivery claim() { return queue.dequeue("jobs").orElseThrow(); }

    @Test void restartLosesQueuesAndOldReceiptsCannotAckReusedIds() {
        long id = queue.enqueue("jobs", "original", HIGH, null);
        Delivery before = claim();
        queue = new QueueService(clock);
        assertTrue(queue.metrics().isEmpty(), "A new process must start with an empty registry");
        assertThrows(QueueService.NotFound.class, () -> queue.dequeue("jobs"));
        queue.create("jobs", 30_000, 2);
        long reused = queue.enqueue("jobs", "new", HIGH, null);
        Delivery after = claim();
        assertEquals(id, reused);
        assertFalse(queue.acknowledge("jobs", reused, before.receipt()));
        assertTrue(queue.acknowledge("jobs", reused, after.receipt()));
    }

    @Test void rejectsAVisibilityTimeoutThatCouldLeaveAcceptedWorkUndeliverable() {
        long onlyFitsAtCreation = Long.MAX_VALUE - clock.epochMillis();
        assertThrows(IllegalArgumentException.class, () -> queue.create("overflow", onlyFitsAtCreation, 1));
        assertThrows(QueueService.NotFound.class, () -> queue.enqueue("overflow", "job", HIGH, null));
        long year = Duration.ofDays(365).toMillis();
        assertThrows(IllegalArgumentException.class, () -> queue.create("too-long", year + 1, 0));
        queue.create("max", year, 0);
        queue.enqueue("max", "job", LOW, null);
        clock.advance(1);
        assertEquals(clock.epochMillis() + year, queue.dequeue("max").orElseThrow().leaseUntilMs());
    }

    @Test void currentReceiptStaysValidAfterTtlUntilLeaseEnds() {
        long id = queue.enqueue("jobs", "order", LOW, 10_000L);
        clock.advance(2_000);
        Delivery d = claim();
        clock.advance(8_000); // Exactly at TTL, with 22 seconds left on the lease.
        assertEquals(1, queue.metrics("jobs").inFlight());
        assertTrue(queue.dequeue("jobs").isEmpty());
        clock.advance(21_999);
        assertTrue(queue.acknowledge("jobs", id, d.receipt()));
        assertFalse(queue.acknowledge("jobs", id, d.receipt()));
        clock.advance(1);
        assertTrue(queue.dequeue("jobs").isEmpty());
        assertEquals(0, queue.metrics("jobs").expired());
    }

    @ParameterizedTest @ValueSource(longs = {1, 30_000})
    void expiryBeforeOrAtLeaseEndNeverRetriesOrDeadLetters(long ttl) {
        queue.create("one", 30_000, 0);
        for (String name : new String[]{"one", "jobs"}) {
            long id = queue.enqueue(name, "work", HIGH, ttl);
            Delivery d = queue.dequeue(name).orElseThrow();
            clock.advance(30_000);
            assertFalse(queue.acknowledge(name, id, d.receipt()));
            assertTrue(queue.dequeue(name).isEmpty());
            assertEquals(1, queue.metrics(name).expired());
            assertEquals(0, queue.metrics(name).deadLettered());
        }
    }

    @Test void retryDoesNotResetTtlOrAcceptOldReceipt() {
        long id = queue.enqueue("jobs", "once", HIGH, 35_000L);
        Delivery a = claim();
        clock.advance(30_000);
        Delivery b = claim();
        assertEquals(id, b.messageId());
        assertNotEquals(a.receipt(), b.receipt());
        assertEquals(2, b.deliveryNumber());
        assertFalse(queue.acknowledge("jobs", id, a.receipt()));
        clock.advance(30_000);
        assertTrue(queue.dequeue("jobs").isEmpty());
        assertEquals(1, queue.metrics("jobs").expired());
    }

    @Test void retryWindowCanCloseWhileTheQueueIsIdle() {
        queue.enqueue("jobs", "still has two retries", HIGH, 35_000L);
        claim();
        clock.advance(35_000); // A retry would have been possible from 30s to 35s.
        assertTrue(queue.dequeue("jobs").isEmpty());
        QueueMetrics m = queue.metrics("jobs");
        assertEquals(1, m.expired());
        assertEquals(0, m.deadLettered());
        assertEquals(1.0 / 60, m.enqueueRate());
    }

    @Test void newHighOvertakesTheReadyBacklogButCannotRevokeALease() {
        long working = queue.enqueue("jobs", "working", LOW, null);
        long waiting = queue.enqueue("jobs", "waiting", LOW, null);
        Delivery first = claim();
        assertEquals(working, first.messageId());
        long urgent = queue.enqueue("jobs", "urgent", HIGH, null);
        Delivery next = claim();
        assertEquals(urgent, next.messageId());
        assertFalse(queue.acknowledge("jobs", working, next.receipt()));
        assertTrue(queue.acknowledge("jobs", working, first.receipt()));
        assertTrue(queue.acknowledge("jobs", urgent, next.receipt()));
        assertEquals(waiting, claim().messageId());
    }

    @Test void claimOneMillisecondBeforeTtlGetsTheFullLease() {
        long id = queue.enqueue("jobs", "nearly expired", HIGH, 10_000L);
        clock.advance(9_999);
        Delivery lease = claim();
        assertEquals(clock.epochMillis() + 30_000, lease.leaseUntilMs());
        clock.advance(29_999);
        assertTrue(queue.acknowledge("jobs", id, lease.receipt()));
        assertEquals(0, queue.metrics("jobs").expired());
    }

    @Test void finalFailureBeforeTtlIsPreservedEvenWhenObservedAfterBoth() {
        queue.create("zero", 100, 0);
        queue.enqueue("zero", "failed", LOW, 101L);
        queue.dequeue("zero").orElseThrow();
        clock.advance(200);
        assertEquals(1, queue.metrics("zero").deadLettered());
        assertEquals(0, queue.metrics("zero").expired());
        assertTrue(queue.dequeue("zero").isEmpty());
        assertEquals(1, queue.metrics("zero").deadLettered());
    }

    @Test void twoRetriesAllowThreeClaimsAndOneDeadLetter() {
        long id = queue.enqueue("jobs", "poison", MEDIUM, null);
        for (int attempt = 1; attempt <= 3; attempt++) {
            Delivery d = claim();
            assertEquals(id, d.messageId());
            assertEquals(attempt, d.deliveryNumber());
            clock.advance(29_999);
            assertTrue(queue.dequeue("jobs").isEmpty());
            clock.advance(1);
        }
        assertTrue(queue.dequeue("jobs").isEmpty());
        assertEquals(1, queue.metrics("jobs").deadLettered());
        assertEquals(0, queue.metrics("jobs").inFlight());
    }

    @Test void strictPriorityAndFifoEvenWhenTimestampsTie() {
        long low = queue.enqueue("jobs", "l", LOW, null);
        long medium = queue.enqueue("jobs", "m", MEDIUM, null);
        long high1 = queue.enqueue("jobs", "a", HIGH, null);
        long high2 = queue.enqueue("jobs", "b", HIGH, null);
        assertEquals(high1, claim().messageId());
        assertEquals(high2, claim().messageId());
        assertEquals(medium, claim().messageId());
        assertEquals(low, claim().messageId());
        assertTrue(queue.dequeue("jobs").isEmpty());
    }

    @Test void simultaneousLeaseTimeoutsFollowClaimOrderEvenWhenIdsAreReversed() {
        queue.create("one-shot", 100, 0);
        long low = queue.enqueue("one-shot", "low", LOW, null);
        long high = queue.enqueue("one-shot", "high", HIGH, null);
        assertEquals(high, queue.dequeue("one-shot").orElseThrow().messageId());
        assertEquals(low, queue.dequeue("one-shot").orElseThrow().messageId());

        clock.advance(100);
        var failed = queue.getQueue("one-shot").deadLetters();
        assertEquals(2, failed.size());
        assertEquals(high, failed.getFirst().id());
        assertEquals(low, failed.getLast().id());
    }

    @Test void rollbackReversesReportedTimestampsButNotLeaseOrder() {
        queue.enqueue("jobs", "first", HIGH, null);
        queue.enqueue("jobs", "second", HIGH, null);
        Delivery first = claim();
        clock.advance(2_000);
        clock.shiftWallTime(-5_000);
        Delivery second = claim();
        assertEquals(first.leaseUntilMs() - 3_000, second.leaseUntilMs());

        clock.advance(28_000); // 30 s elapsed for the first claim, 28 s for the second.
        assertFalse(queue.acknowledge("jobs", first.messageId(), first.receipt()));
        assertEquals(1, queue.metrics("jobs").inFlight());
        Delivery retry = claim();
        assertEquals(first.messageId(), retry.messageId());
        assertEquals(2, retry.deliveryNumber());
        assertEquals(clock.epochMillis() + 30_000, retry.leaseUntilMs());
        assertTrue(queue.acknowledge("jobs", second.messageId(), second.receipt()));
    }

    @Test void forwardWallJumpCannotEndALiveLeaseOrPreventSoftTtlAck() {
        long id = queue.enqueue("jobs", "work", HIGH, 10_000L);
        Delivery delivery = claim();
        clock.shiftWallTime(60_000);
        clock.advance(29_999);
        assertTrue(queue.acknowledge("jobs", id, delivery.receipt()));
        assertEquals(0, queue.metrics("jobs").expired());
    }

    @ParameterizedTest @ValueSource(longs = {-120_000, 120_000})
    void wallAdjustmentsLeaveTtlAgeAndRateWindowsAlone(long shift) {
        queue.enqueue("jobs", "expires", LOW, 10_000L);
        queue.enqueue("jobs", "processed", HIGH, null);
        Delivery d = claim();
        assertTrue(queue.acknowledge("jobs", d.messageId(), d.receipt()));
        clock.shiftWallTime(shift);
        clock.advance(9_999);
        QueueMetrics m = queue.metrics("jobs");
        assertEquals(1, m.low());
        assertEquals(9.999, m.oldestAgeSeconds());
        assertEquals(2.0 / 60, m.enqueueRate());
        assertEquals(1.0 / 60, m.ackRate());
        clock.advance(1);
        assertEquals(1, queue.metrics("jobs").expired());
        clock.advance(50_000);
        assertEquals(0, queue.metrics("jobs").enqueueRate());
        assertEquals(0, queue.metrics("jobs").ackRate());
    }

    @ParameterizedTest @ValueSource(longs = {0, 1})
    void rejectsUnrepresentableTtlEvenAtStartup(long elapsed) {
        clock.advance(elapsed);
        assertThrows(IllegalArgumentException.class, () -> queue.enqueue("jobs", "bad", HIGH, Long.MAX_VALUE));
        assertTrue(queue.dequeue("jobs").isEmpty());
    }

    @Test void retryRejoinsExpiryOrderWithItsOriginalDeadline() {
        queue.enqueue("jobs", "retry", LOW, 35_000L);
        claim();
        queue.enqueue("jobs", "longer", HIGH, 60_000L);
        clock.advance(30_000);
        assertEquals(1, queue.metrics("jobs").low());
        clock.advance(5_000);
        QueueMetrics m = queue.metrics("jobs");
        assertEquals(1, m.expired());
        assertEquals(0, m.low());
        assertEquals("longer", claim().payload());
        assertTrue(queue.dequeue("jobs").isEmpty());
    }

    @Test void retryKeepsItsPlaceAndOnlyCurrentReceiptCanAck() {
        long first = queue.enqueue("jobs", "first", LOW, null);
        Delivery old = claim();
        long second = queue.enqueue("jobs", "second", LOW, null);
        clock.advance(30_000);
        Delivery current = claim();
        assertEquals(first, current.messageId());
        queue.create("other", 200, 0);
        assertFalse(queue.acknowledge("other", first, current.receipt()));
        assertFalse(queue.acknowledge("jobs", first, old.receipt()));
        assertEquals(1, queue.metrics("jobs").inFlight());
        assertTrue(queue.acknowledge("jobs", first, current.receipt()));
        assertEquals(second, claim().messageId());
    }

    @Test void readyExpiryAndOldestAgeExcludeLeasedMessages() {
        queue.enqueue("jobs", "expires", LOW, 2_000L);
        queue.enqueue("jobs", "leased", HIGH, null);
        claim();
        clock.advance(1_000);
        queue.enqueue("jobs", "waiting", MEDIUM, null);
        clock.advance(1_000);
        QueueMetrics m = queue.metrics("jobs");
        assertEquals(1.0, m.oldestAgeSeconds());
        assertEquals(0, m.low());
        assertEquals(0, m.high());
        assertEquals(1, m.medium());
        assertEquals(1, m.expired());
        assertEquals(1, m.inFlight());
        assertEquals("waiting", claim().payload());
        assertEquals(0, queue.metrics("jobs").oldestAgeSeconds());
    }

    @Test void rateWindowCountsOnlySuccessfulOperationsOnce() {
        queue.enqueue("jobs", "a", LOW, null);
        clock.advance(1_000);
        Delivery d = claim();
        assertTrue(queue.acknowledge("jobs", d.messageId(), d.receipt()));
        assertFalse(queue.acknowledge("jobs", d.messageId(), d.receipt()));
        assertEquals(1.0/60, queue.metrics("jobs").enqueueRate());
        clock.advance(59_000);
        assertEquals(0, queue.metrics("jobs").enqueueRate());
        assertEquals(1.0/60, queue.metrics("jobs").ackRate());
        clock.advance(1_000);
        assertEquals(0, queue.metrics("jobs").ackRate());
    }

    @Test void firstScrapeAfterWorkerCrashRequeuesOnceWithoutSpendingAnotherAttempt() {
        long id = queue.enqueue("jobs", "order", HIGH, null);
        Delivery first = claim();
        assertFalse(queue.acknowledge("jobs", id, "wrong receipt"));
        clock.advance(29_999);
        assertTrue(queue.dequeue("jobs").isEmpty());

        clock.advance(5_001); // No request ran at the 30-second timeout.
        QueueMetrics snapshot = queue.metrics().getFirst();
        assertEquals(1, snapshot.high());
        assertEquals(0, snapshot.inFlight());
        assertEquals(35.0, snapshot.oldestAgeSeconds());
        assertEquals(1.0 / 60, snapshot.enqueueRate());
        assertEquals(snapshot, queue.metrics("jobs"));

        Delivery retry = claim();
        assertEquals(id, retry.messageId());
        assertEquals(2, retry.deliveryNumber());
        assertEquals(clock.epochMillis() + 30_000, retry.leaseUntilMs());
        assertNotEquals(first.receipt(), retry.receipt());
        assertFalse(queue.acknowledge("jobs", id, first.receipt()));
        assertTrue(queue.acknowledge("jobs", id, retry.receipt()));
    }

    @Test void aLaterOrderCanBeClaimedWhileTheFirstIsLeased() {
        queue.enqueue("jobs", "order 42", HIGH, null);
        Delivery a = claim();
        clock.advance(5_000);
        long other = queue.enqueue("jobs", "order 43", HIGH, null);
        clock.advance(1_000);
        assertEquals(other, claim().messageId());
        assertEquals(2, queue.metrics("jobs").inFlight());
        clock.advance(14_000);
        assertTrue(queue.acknowledge("jobs", a.messageId(), a.receipt()));
    }

    @Test void oldestReadyMessageNeedNotBeTheHighestPriority() {
        queue.enqueue("jobs", "older", LOW, null);
        clock.advance(1_500);
        queue.enqueue("jobs", "urgent", HIGH, null);
        assertEquals(1.5, queue.metrics("jobs").oldestAgeSeconds());
        assertEquals("urgent", claim().payload());
    }

    @Test void rollingBucketsForgetIdleSecondsAndCountMultipleEventsInOneSecond() {
        queue.enqueue("jobs", "a", LOW, null);
        queue.enqueue("jobs", "b", LOW, null);
        assertEquals(2.0 / 60, queue.metrics("jobs").enqueueRate());
        clock.advance(120_000);
        assertEquals(0, queue.metrics("jobs").enqueueRate());
        queue.enqueue("jobs", "c", HIGH, null);
        assertEquals(1.0 / 60, queue.metrics("jobs").enqueueRate());
    }

    @Test void expiredLeaseIsReconsideredBeforeChoosingTheHighestPriority() {
        queue.enqueue("jobs", "retry", HIGH, null);
        Delivery a = claim();
        clock.advance(30_000);
        queue.enqueue("jobs", "lower", LOW, null);
        Delivery b = claim();
        assertEquals(a.messageId(), b.messageId());
        assertEquals(2, b.deliveryNumber());
        assertEquals("lower", claim().payload());
    }

    @Test void deadLettersRetainPayloadAndAttemptCountWithoutExposingMutableState() {
        queue.create("no-retries", 100, 0);
        long id = queue.enqueue("no-retries", "failed", MEDIUM, null);
        Delivery delivery = queue.dequeue("no-retries").orElseThrow();
        clock.advance(100);
        assertFalse(queue.acknowledge("no-retries", id, delivery.receipt()));
        var dead = queue.getQueue("no-retries").deadLetters();
        assertEquals(1, dead.size());
        assertEquals(id, dead.getFirst().id());
        assertEquals("failed", dead.getFirst().payload());
        assertEquals(1, dead.getFirst().deliveries());
        assertThrows(UnsupportedOperationException.class, dead::clear);
    }
}
