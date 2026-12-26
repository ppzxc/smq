package io.github.ppzxc.smq.verification;

import io.github.ppzxc.smq.Chunk;
import io.github.ppzxc.smq.ListenerObserver;
import io.github.ppzxc.smq.ListenerOptions;
import io.github.ppzxc.smq.MessageId;
import io.github.ppzxc.smq.Outcome;
import io.github.ppzxc.smq.Outcomes;
import io.github.ppzxc.smq.OutgoingMessage;
import io.github.ppzxc.smq.Queue;
import io.github.ppzxc.smq.QueueCounts;
import io.github.ppzxc.smq.QueueListener;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

final class ConcurrentLoad {

    static final List<Load> LOADS = List.of(
            new Load("sqlite-concurrent-single", 64, 1, 0, Consumption.PULL),
            new Load("sqlite-concurrent-batch", 8, 100, 0, Consumption.PULL),
            new Load("sqlite-concurrent-many-batches", 64, 100, 0, Consumption.PULL),
            new Load("sqlite-concurrent-backlog", 8, 100, 100_000, Consumption.PULL),
            new Load("sqlite-concurrent-listen", 64, 1, 0, Consumption.LISTEN),
            new Load("sqlite-concurrent-listen-async", 64, 1, 0, Consumption.LISTEN_ASYNC));

    private static final double MIN_OUT_TO_IN = 0.8;
    private static final int PAYLOAD_BYTES = 512;
    private static final int PRELOAD_BATCH = 1_000;
    private static final int MAX_ERROR_MESSAGES = 5;
    private static final long WARMUP_SECONDS = 1L;
    private static final long DRAIN_SECONDS = 10L;
    private static final long STOP_GRACE_SECONDS = 5L;
    private static final long STAGE_MILLIS = 20L;
    private static final Duration PULL_WAIT = Duration.ofMillis(100);
    private static final Duration DRAIN_CHECK = Duration.ofMillis(10);
    private static final Duration LISTENER_LEASE = Duration.ofMinutes(5);

    private final Load load;
    private final Queue queue;
    private final ExecutorService publishers;
    private final ExecutorService consumers = Executors.newCachedThreadPool();
    private final LongAdder published = new LongAdder();
    private final LongAdder acked = new LongAdder();
    private final LongAdder stale = new LongAdder();
    private final LongAdder errors = new LongAdder();
    private final Collection<Long> latencies = new ConcurrentLinkedQueue<>();
    private final List<String> errorMessages = new CopyOnWriteArrayList<>();

    ConcurrentLoad(final Load load, final Queue queue) {
        this.load = load;
        this.queue = queue;
        this.publishers = Executors.newFixedThreadPool(load.publishers());
    }

    Result run(final int measureSeconds) throws InterruptedException {
        final long windowStart;
        final long windowEnd;
        final long drainEnd;
        final Sample start;
        final Sample end;
        for (int i = 0; i < load.preload() / PRELOAD_BATCH; i++) {
            attempt(() -> publish(messages(PRELOAD_BATCH)));
        }
        windowStart = System.nanoTime() + TimeUnit.SECONDS.toNanos(WARMUP_SECONDS);
        windowEnd = windowStart + TimeUnit.SECONDS.toNanos(measureSeconds);
        drainEnd = windowEnd + TimeUnit.SECONDS.toNanos(DRAIN_SECONDS);
        for (int i = 0; i < load.publishers(); i++) {
            publishers.execute(() -> publishUntil(windowStart, windowEnd));
        }
        if (load.consumption() == Consumption.PULL) {
            for (int i = 0; i < load.consumption().consumers; i++) {
                consumers.execute(() -> consumeUntil(drainEnd));
            }
        } else {
            consumers.execute(() -> attempt(() -> listenUntil(drainEnd)));
        }
        publishers.shutdown();
        consumers.shutdown();
        TimeUnit.NANOSECONDS.sleep(windowStart - System.nanoTime());
        start = sample();
        TimeUnit.NANOSECONDS.sleep(windowEnd - System.nanoTime());
        end = sample();
        awaitStop(publishers, drainEnd, "publishers");
        awaitStop(consumers, drainEnd, "consumers");
        return result(start, end);
    }

    private void publishUntil(final long windowStart, final long windowEnd) {
        final List<OutgoingMessage> batch;
        batch = messages(load.batch());
        while (System.nanoTime() < windowEnd) {
            attempt(() -> {
                final long started;
                final long finished;
                started = System.nanoTime();
                publish(batch);
                finished = System.nanoTime();
                return finished < windowStart || latencies.add(finished - started);
            });
        }
    }

    private int publish(final List<OutgoingMessage> batch) {
        queue.publish(batch);
        published.add(batch.size());
        return batch.size();
    }

    private void consumeUntil(final long drainEnd) {
        while (System.nanoTime() < drainEnd && !drained()) {
            attempt(this::consume);
        }
    }

    private boolean listenUntil(final long drainEnd) throws InterruptedException {
        try (ExecutorService completer = Executors.newSingleThreadExecutor();
                QueueListener listener = listen(
                        CompletableFuture.delayedExecutor(STAGE_MILLIS, TimeUnit.MILLISECONDS, completer))) {
            while (System.nanoTime() < drainEnd && !drained()) {
                Thread.sleep(DRAIN_CHECK);
            }
            listener.stop();
        }
        return drained();
    }

    private QueueListener listen(final Executor stages) {
        final ListenerOptions options;
        options = new ListenerOptions(
                load.consumption().consumers,
                load.consumption().chunk,
                Duration.ZERO,
                LISTENER_LEASE,
                new ListenerObserver() {
                    @Override
                    public void onOutcomes(final Outcomes outcomes) {
                        count(outcomes);
                    }

                    @Override
                    public void onError(final String name, final List<MessageId> messages, final Throwable error) {
                        fail(String.valueOf(error));
                    }
                });
        if (load.consumption() == Consumption.LISTEN) {
            return queue.listen(options, message -> {});
        }
        return queue.listenAsync(options, message -> CompletableFuture.supplyAsync(() -> true, stages));
    }

    private boolean drained() {
        return publishers.isTerminated() && acked.sum() >= published.sum();
    }

    private boolean consume() throws InterruptedException {
        final Chunk chunk;
        chunk = queue.pull(load.consumption().chunk, PULL_WAIT);
        if (chunk.isEmpty()) {
            return false;
        }
        count(queue.settle(chunk.ackAll()));
        return true;
    }

    private void count(final Outcomes outcomes) {
        for (final Outcome outcome : outcomes.byMessage().values()) {
            (outcome == Outcome.OK ? acked : stale).increment();
        }
    }

    private void attempt(final Callable<?> action) {
        Attempt.failureOf(action).ifPresent(failure -> fail(String.valueOf(failure)));
    }

    private void fail(final String message) {
        errors.increment();
        if (errorMessages.size() < MAX_ERROR_MESSAGES) {
            errorMessages.add(message);
        }
    }

    private void awaitStop(final ExecutorService executor, final long drainEnd, final String name)
            throws InterruptedException {
        final long limit;
        limit = drainEnd + TimeUnit.SECONDS.toNanos(STOP_GRACE_SECONDS) - System.nanoTime();
        if (!executor.awaitTermination(limit, TimeUnit.NANOSECONDS)) {
            fail(name + " did not stop");
            executor.shutdownNow();
        }
    }

    private Sample sample() {
        final QueueCounts counts;
        counts = queue.counts();
        return new Sample(System.nanoTime(), published.sum(), acked.sum(), counts.ready() + counts.leased());
    }

    private Result result(final Sample start, final Sample end) {
        final double seconds;
        final double inPerSecond;
        final double outPerSecond;
        final List<Long> measured;
        final List<String> failures;
        seconds = (end.nanos() - start.nanos()) / 1_000_000_000.0;
        inPerSecond = (end.published() - start.published()) / seconds;
        outPerSecond = (end.acked() - start.acked()) / seconds;
        measured = List.copyOf(latencies);
        failures = new ArrayList<>();
        if (inPerSecond <= 0.0) {
            failures.add("nothing was published in the window");
        }
        if (outPerSecond < inPerSecond * MIN_OUT_TO_IN) {
            failures.add(String.format(
                    Locale.ROOT,
                    "OUT is %.1f%% of IN, minimum is %.0f%%",
                    outPerSecond / inPerSecond * 100.0,
                    MIN_OUT_TO_IN * 100.0));
        }
        if (errors.sum() != 0L) {
            failures.add("errors=" + errors.sum());
        }
        if (stale.sum() != 0L) {
            failures.add("stale=" + stale.sum());
        }
        if (published.sum() != acked.sum()) {
            failures.add("published=" + published.sum() + " acked=" + acked.sum() + " after a drain of at most "
                    + DRAIN_SECONDS + "s");
        }
        return new Result(
                load,
                inPerSecond,
                outPerSecond,
                BenchmarkMain.percentileMillis(measured, 50.0),
                BenchmarkMain.percentileMillis(measured, 99.0),
                BenchmarkMain.maxMillis(measured),
                start.backlog(),
                end.backlog(),
                published.sum(),
                acked.sum(),
                stale.sum(),
                errors.sum(),
                List.copyOf(errorMessages),
                List.copyOf(failures));
    }

    private static List<OutgoingMessage> messages(final int count) {
        return Collections.nCopies(count, OutgoingMessage.of(new byte[PAYLOAD_BYTES]));
    }

    enum Consumption {
        PULL(4, 500),
        LISTEN(256, 1),
        LISTEN_ASYNC(1_000, 1);

        private final int consumers;
        private final int chunk;

        Consumption(final int consumers, final int chunk) {
            this.consumers = consumers;
            this.chunk = chunk;
        }
    }

    record Load(String name, int publishers, int batch, int preload, Consumption consumption) {}

    private record Sample(long nanos, long published, long acked, long backlog) {}

    record Result(
            Load load,
            double inPerSecond,
            double outPerSecond,
            double p50Ms,
            double p99Ms,
            double maxMs,
            long backlogStart,
            long backlogEnd,
            long published,
            long acked,
            long stale,
            long errors,
            List<String> errorMessages,
            List<String> failures) {

        boolean pass() {
            return failures.isEmpty();
        }

        String summary() {
            return String.format(
                    Locale.ROOT,
                    "%-34s IN/s=%.0f OUT/s=%.0f publish p50=%.3fms p99=%.3fms max=%.3fms backlog=%d..%d"
                            + " published=%d acked=%d stale=%d errors=%d %s%n",
                    load.name(),
                    inPerSecond,
                    outPerSecond,
                    p50Ms,
                    p99Ms,
                    maxMs,
                    backlogStart,
                    backlogEnd,
                    published,
                    acked,
                    stale,
                    errors,
                    pass() ? "PASS" : "FAIL " + failures);
        }

        String json() {
            return String.format(
                    Locale.ROOT,
                    "\n    {\"name\":\"%s\",\"pass\":%b,\"consumption\":\"%s\",\"consumers\":%d,"
                            + "\"chunk\":%d,\"publishers\":%d,\"publishBatch\":%d,"
                            + "\"inPerSecond\":%.3f,\"outPerSecond\":%.3f,\"errors\":%d,\"stale\":%d,"
                            + "\"p50Ms\":%.4f,\"p99Ms\":%.4f,\"maxMs\":%.4f,"
                            + "\"backlogStart\":%d,\"backlogEnd\":%d,\"published\":%d,\"acked\":%d,"
                            + "\"errorMessages\":%s,\"failures\":%s}",
                    BenchmarkMain.escape(load.name()),
                    pass(),
                    load.consumption(),
                    load.consumption().consumers,
                    load.consumption().chunk,
                    load.publishers(),
                    load.batch(),
                    inPerSecond,
                    outPerSecond,
                    errors,
                    stale,
                    p50Ms,
                    p99Ms,
                    maxMs,
                    backlogStart,
                    backlogEnd,
                    published,
                    acked,
                    BenchmarkMain.stringArray(errorMessages),
                    BenchmarkMain.stringArray(failures));
        }
    }
}
