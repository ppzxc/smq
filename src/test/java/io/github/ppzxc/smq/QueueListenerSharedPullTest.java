package io.github.ppzxc.smq;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(value = 30L, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class QueueListenerSharedPullTest {

    private static final int WORKERS = 4;
    private static final Duration SHORT_WAIT = Duration.ofMillis(10L);

    @TempDir
    Path dir;

    @FunctionalInterface
    private interface Pull {
        Chunk pull(int max, Duration leaseDuration) throws InterruptedException;
    }

    @Test
    void idleWorkersPullOneAtATime() {
        final Queue delegate;
        final Queue queue;
        final AtomicInteger pulling;
        final AtomicInteger maximum;
        final CountDownLatch pulled;
        try (Smq smq = Smq.inMemory().open()) {
            delegate = smq.declare("q", QueueOptions.defaults());
            pulling = new AtomicInteger();
            maximum = new AtomicInteger();
            pulled = new CountDownLatch(20);
            queue = pullingWith(delegate, (max, lease) -> {
                maximum.accumulateAndGet(pulling.incrementAndGet(), Math::max);
                try {
                    return delegate.pull(max, SHORT_WAIT, lease);
                } finally {
                    pulling.decrementAndGet();
                    pulled.countDown();
                }
            });
            try (QueueListener listener =
                    QueueListener.start(queue, options(ListenerObserver.ignoring()), message -> {})) {
                await(pulled);
                listener.close();
            }
            assertEquals(1, maximum.get(), "idle workers must share one pull");
        }
    }

    @Test
    void sharedPullIsLimitedWhenManyWorkersWait() {
        final Queue delegate;
        final Queue queue;
        final AtomicInteger maximum;
        final CountDownLatch limited;
        try (Smq smq = Smq.inMemory().open()) {
            delegate = smq.declare("q", QueueOptions.defaults());
            maximum = new AtomicInteger();
            limited = new CountDownLatch(5);
            queue = pullingWith(delegate, (max, lease) -> {
                maximum.accumulateAndGet(max, Math::max);
                if (max >= 100) {
                    limited.countDown();
                }
                return delegate.pull(max, SHORT_WAIT, lease);
            });
            try (QueueListener listener = QueueListener.start(
                    queue,
                    new ListenerOptions(150, 1, Duration.ZERO, Duration.ofSeconds(30L), ListenerObserver.ignoring()),
                    message -> {})) {
                await(limited);
                listener.close();
            }
            assertEquals(100, maximum.get(), "one pull must not load a message for every one of many workers");
        }
    }

    @Test
    void everyWaitingWorkerStartsAMessageOfTheSharedPull() {
        assertAll(
                () -> verifyMessagesStartTogether(Smq.inMemory().open(), false),
                () -> verifyMessagesStartTogether(
                        Smq.sqlite(dir.resolve("together.db")).open(), false),
                () -> verifyMessagesStartTogether(
                        Smq.sqlite(dir.resolve("together-async.db")).open(), true));
    }

    @Test
    void singleActiveConsumerQueueIsHandledOneMessageAtATimeInOrder() {
        assertAll(
                () -> verifySingleActiveConsumer(Smq.inMemory().open()),
                () -> verifySingleActiveConsumer(
                        Smq.sqlite(dir.resolve("single-active.db")).open()));
    }

    @Test
    void stopReturnsEveryMessageOfTheSharedPullToTheQueue() {
        assertAll(
                () -> verifyStopAfterPull(Smq.inMemory().open()),
                () -> verifyStopAfterPull(Smq.sqlite(dir.resolve("stop.db")).open()));
    }

    @Test
    void interruptedWaitingWorkerReturnsItsMessageAndEnds() {
        final Queue delegate;
        final Queue queue;
        final Collection<Thread> workers;
        final CountDownLatch allStarted;
        final CompletableFuture<Thread> interrupted;
        final Collection<Integer> deliveryCounts;
        final CountDownLatch handled;
        final AtomicBoolean interruptedInHandler;
        final List<Class<?>> errors;
        final ListenerObserver observer;
        try (Smq smq = Smq.inMemory().open()) {
            delegate = smq.declare("q", QueueOptions.defaults());
            workers = new ConcurrentLinkedQueue<>();
            allStarted = new CountDownLatch(WORKERS);
            interrupted = new CompletableFuture<>();
            deliveryCounts = new ConcurrentLinkedQueue<>();
            handled = new CountDownLatch(WORKERS);
            interruptedInHandler = new AtomicBoolean();
            errors = new CopyOnWriteArrayList<>();
            observer = new ListenerObserver() {
                @Override
                public void onError(
                        final @NonNull String name,
                        final @NonNull List<MessageId> messages,
                        final @NonNull Throwable error) {
                    errors.add(error.getClass());
                }
            };
            queue = pullingWith(delegate, (max, lease) -> {
                if (max == WORKERS && workers.size() == WORKERS && !interrupted.isDone()) {
                    final Thread worker;
                    worker = workers.stream()
                            .filter(candidate -> !Thread.currentThread().equals(candidate))
                            .findFirst()
                            .orElseThrow();
                    worker.interrupt();
                    interrupted.complete(worker);
                    delegate.publish(messages(WORKERS));
                }
                return delegate.pull(max, SHORT_WAIT, lease);
            });
            delegate.publish(messages(WORKERS));
            try (QueueListener listener = QueueListener.start(queue, options(observer), message -> {
                if (!interrupted.isDone()) {
                    workers.add(Thread.currentThread());
                    allStarted.countDown();
                    await(allStarted);
                    return;
                }
                interruptedInHandler.compareAndSet(false, Thread.currentThread().isInterrupted());
                joinWithin(interrupted.join());
                deliveryCounts.add(message.deliveryCount());
                handled.countDown();
            })) {
                await(handled);
                listener.close();
            }
            assertEquals(
                    List.of(false, List.of(1, 1, 1, 2), List.of(InterruptedException.class), false, 0L, 0L),
                    List.of(
                            interrupted.join().isAlive(),
                            deliveryCounts.stream().sorted().toList(),
                            errors,
                            interruptedInHandler.get(),
                            delegate.counts().ready(),
                            delegate.counts().leased()),
                    "an interrupted waiting worker must NACK its message, report the interrupt, and end");
        }
    }

    private static void verifyMessagesStartTogether(final Smq smq, final boolean async) {
        final Queue delegate;
        final Queue queue;
        final CountDownLatch allStarted;
        final AtomicInteger calls;
        final MessageHandler handler;
        final ListenerOptions options;
        try (smq) {
            delegate = smq.declare("q", QueueOptions.defaults());
            queue = publishingOnceAllWait(delegate, () -> {});
            allStarted = new CountDownLatch(WORKERS);
            calls = new AtomicInteger();
            options = options(ListenerObserver.ignoring());
            handler = message -> {
                calls.incrementAndGet();
                allStarted.countDown();
                await(allStarted);
            };
            try (QueueListener listener = async
                    ? QueueListener.startAsync(queue, options, message -> {
                        handler.handle(message);
                        return CompletableFuture.completedFuture(null);
                    })
                    : QueueListener.start(queue, options, handler)) {
                await(allStarted);
                listener.close();
            }
            assertEquals(
                    List.of(WORKERS, 0L, 0L),
                    List.of(
                            calls.get(),
                            delegate.counts().ready(),
                            delegate.counts().leased()),
                    "messages of one pull must run at the same time and each be ACKed once");
        }
    }

    private static void verifySingleActiveConsumer(final Smq smq) {
        final Queue queue;
        final int count;
        final AtomicInteger active;
        final AtomicInteger maximum;
        final List<Integer> order;
        final CountDownLatch handled;
        try (smq) {
            queue = smq.declare("q", QueueOptions.defaults().singleActiveConsumer(true));
            count = 20;
            active = new AtomicInteger();
            maximum = new AtomicInteger();
            order = new CopyOnWriteArrayList<>();
            handled = new CountDownLatch(count);
            queue.publish(IntStream.range(0, count)
                    .mapToObj(i -> OutgoingMessage.of(new byte[] {(byte) i}))
                    .toList());
            try (QueueListener listener = queue.listen(options(ListenerObserver.ignoring()), message -> {
                maximum.accumulateAndGet(active.incrementAndGet(), Math::max);
                order.add((int) message.payload().toByteArray()[0]);
                sleep(Duration.ofMillis(2L));
                active.decrementAndGet();
                handled.countDown();
            })) {
                await(handled);
                listener.close();
            }
            assertEquals(
                    List.of(1, IntStream.range(0, count).boxed().toList()),
                    List.of(maximum.get(), order),
                    "a single active consumer queue must be handled in order");
        }
    }

    private static void verifyStopAfterPull(final Smq smq) {
        final Queue delegate;
        final Queue queue;
        final CompletableFuture<QueueListener> self;
        final CountDownLatch stopped;
        final AtomicInteger calls;
        try (smq) {
            delegate = smq.declare("q", QueueOptions.defaults());
            self = new CompletableFuture<>();
            stopped = new CountDownLatch(1);
            calls = new AtomicInteger();
            queue = publishingOnceAllWait(delegate, () -> {
                self.join().stop();
                stopped.countDown();
            });
            try (QueueListener listener = QueueListener.start(
                    queue, options(ListenerObserver.ignoring()), message -> calls.incrementAndGet())) {
                self.complete(listener);
                await(stopped);
                listener.close();
            }
            assertEquals(
                    List.of(0, (long) WORKERS, 0L),
                    List.of(
                            calls.get(),
                            delegate.counts().ready(),
                            delegate.counts().leased()),
                    "messages that no handler started must be ready again when the listener ends");
        }
    }

    private static Queue publishingOnceAllWait(final Queue delegate, final Runnable afterPull) {
        final AtomicBoolean published;
        published = new AtomicBoolean();
        return pullingWith(delegate, (max, lease) -> {
            final Chunk chunk;
            if (max < WORKERS || !published.compareAndSet(false, true)) {
                return delegate.pull(max, SHORT_WAIT, lease);
            }
            delegate.publish(messages(WORKERS));
            chunk = delegate.pull(max, SHORT_WAIT, lease);
            afterPull.run();
            return chunk;
        });
    }

    private static Queue pullingWith(final Queue delegate, final Pull pull) {
        return (Queue) Proxy.newProxyInstance(
                Queue.class.getClassLoader(), new Class<?>[] {Queue.class}, (proxy, method, arguments) -> {
                    if ("pull".equals(method.getName())) {
                        return pull.pull((int) arguments[0], (Duration) arguments[2]);
                    }
                    try {
                        return method.invoke(delegate, arguments);
                    } catch (final InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    private static ListenerOptions options(final ListenerObserver observer) {
        return new ListenerOptions(WORKERS, 1, Duration.ofMinutes(1L), Duration.ofSeconds(30L), observer);
    }

    private static List<OutgoingMessage> messages(final int count) {
        return Collections.nCopies(count, OutgoingMessage.of(new byte[] {1}));
    }

    private static void await(final CountDownLatch latch) {
        try {
            if (!latch.await(10L, TimeUnit.SECONDS)) {
                throw new AssertionError("latch did not open before timeout");
            }
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static void joinWithin(final Thread thread) {
        try {
            if (!thread.join(Duration.ofSeconds(5L))) {
                throw new AssertionError("thread did not end before timeout");
            }
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static void sleep(final Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
