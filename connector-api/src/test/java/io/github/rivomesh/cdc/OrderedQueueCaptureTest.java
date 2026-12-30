package io.github.rivomesh.cdc;

import org.junit.jupiter.api.Test;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

final class OrderedQueueCaptureTest {
    @Test void interruptibleReaderCancelsOnceAndWaitsAgainAfterTimeout() throws Exception {
        var events = new LinkedBlockingQueue<String>();
        var release = new CountDownLatch(1);
        var closed = new java.util.concurrent.atomic.AtomicBoolean();
        var receiver = new SourceAdapter.Receiver() {
            public void committed(SourceTransaction tx) { fail("unexpected delivery"); }
            public void cancelled() { events.add("cancel"); }
        };
        var thread = Thread.ofPlatform().daemon().start(() -> {
            while (true) {
                try { release.await(); return; }
                catch (InterruptedException e) { events.add("interrupt"); }
            }
        });
        try {
            var error = assertThrows(IllegalStateException.class,
                    () -> SourceAdapter.Stream.stopReader(closed,receiver,thread,5,"CLOSE_TIMEOUT"));
            assertEquals("CLOSE_TIMEOUT",error.getMessage());
            assertEquals("cancel",next(events));
            assertEquals("interrupt",next(events));
        } finally {
            release.countDown();
            SourceAdapter.Stream.stopReader(closed,receiver,thread,5000,"CLOSE_TIMEOUT");
        }
        assertFalse(thread.isAlive());
        assertTrue(events.isEmpty());
    }

    @Test void acknowledgesOnlyAfterCommitAndDoesNotCommitValidatedRedeliveryAgain() throws Exception {
        var events = new LinkedBlockingQueue<String>();
        var release = new CountDownLatch(1);
        try (var capture = new Capture(transaction -> {
            events.add("commit:" + transaction.id);
            if (!release.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("test timed out");
        }, events)) {
            capture.messages.add(1);
            capture.messages.add(1);
            capture.messages.add(2);
            capture.start();
            try {
                assertEquals("commit:1", next(events));
                assertNull(events.poll(50, TimeUnit.MILLISECONDS));
            } finally {
                release.countDown();
            }
            assertEquals("ack:1", next(events));
            assertEquals("ack:1", next(events));
            assertEquals("commit:2", next(events));
            assertEquals("ack:2", next(events));
            capture.check();
        }
    }

    @Test void leavesDeliveryUnacknowledgedWhenCommitFails() throws Exception {
        var events = new LinkedBlockingQueue<String>();
        var problem = new IllegalStateException("journal failure");
        var capture = new Capture(transaction -> { throw problem; }, events);
        try (capture) {
            capture.messages.add(1);
            capture.start();
            assertEquals("failure", next(events));
        }
        assertSame(problem, assertThrows(IllegalStateException.class, capture::check));
        assertTrue(events.isEmpty());
    }

    @Test void closeReleasesTheReceiverAndDoesNotAcknowledgeAnInFlightDelivery() throws Exception {
        var events = new LinkedBlockingQueue<String>();
        var cancelled = new CountDownLatch(1);
        var receiver = new SourceAdapter.Receiver() {
            @Override public void committed(SourceTransaction transaction) throws InterruptedException {
                events.add("commit:" + transaction.id);
                if (!cancelled.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("test timed out");
            }

            @Override public void cancelled() { cancelled.countDown(); }
        };
        try (var capture = new Capture(receiver, events)) {
            capture.messages.add(1);
            capture.start();
            assertEquals("commit:1", next(events));
        }
        assertEquals(0, cancelled.getCount());
        assertTrue(events.isEmpty());
    }

    private static String next(BlockingQueue<String> events) throws InterruptedException {
        return events.poll(5, TimeUnit.SECONDS);
    }

    private static final class Capture extends OrderedQueueCapture<Integer, Integer> {
        private final BlockingQueue<Integer> messages = new LinkedBlockingQueue<>();
        private final BlockingQueue<String> events;

        private Capture(SourceAdapter.Receiver receiver, BlockingQueue<String> events) {
            super(0, receiver, "test-queue-capture", "TEST_CLOSE_TIMEOUT");
            this.events = events;
        }

        @Override protected void subscribe(Integer position) {}

        @Override protected Integer receive() throws InterruptedException {
            return messages.poll(10, TimeUnit.MILLISECONDS);
        }

        @Override protected PendingDelivery<Integer> prepare(Integer position, Integer message) {
            if (position.equals(message)) return null;
            var transaction = new SourceTransaction();
            transaction.id = message.toString();
            return new PendingDelivery<>(message, transaction);
        }

        @Override protected void acknowledge(Integer message) { events.add("ack:" + message); }

        @Override protected Exception translateFailure(Exception error) {
            events.add("failure");
            return error;
        }
    }
}
