package io.github.ppzxc.smq.verification;

import io.github.ppzxc.smq.Chunk;
import io.github.ppzxc.smq.Outcome;
import io.github.ppzxc.smq.OutgoingMessage;
import io.github.ppzxc.smq.Queue;
import io.github.ppzxc.smq.QueueCounts;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

final class ConcurrentLoad {

    static final List<Load> LOADS = List.of(
            new Load("sqlite-concurrent-single", 64, 1, 0),
            new Load("sqlite-concurrent-batch", 8, 100, 0),
            new Load("sqlite-concurrent-many-batches", 64, 100, 0),
            new Load("sqlite-concurrent-backlog", 8, 100, 100_000));

    private static final double MIN_OUT_TO_IN = 0.8;
    private static final int PAYLOAD_BYTES = 512;
    private static final int CONSUMERS = 4;
    private static final int CHUNK_SIZE = 500;
    private static final int PRELOAD_BATCH = 1_000;
    private static final int MAX_ERROR_MESSAGES = 5;
    private static final long WARMUP_SECONDS = 1L;
    private static final long DRAIN_SECONDS = 10L;
    private static final long STOP_GRACE_SECONDS = 5L;
    private static final Duration PULL_WAIT = Duration.ofMillis(100);

    private final Load load;
    private final Queue queue;
    private final ExecutorService publishers;
    private final ExecutorService consumers = Executors.newFixedThreadPool(CONSUMERS);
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
        for (int i = 0; i < CONSUMERS; i++) {
            consumers.execute(() -> consumeUntil(drainEnd));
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

    private boolean drained() {
        return publishers.isTerminated() && acked.sum() >= published.sum();
    }

    private boolean consume() throws InterruptedException {
        final Chunk chunk;
        chunk = queue.pull(CHUNK_SIZE, PULL_WAIT);
        if (chunk.isEmpty()) {
            return false;
        }
        for (final Outcome outcome : queue.settle(chunk.ackAll()).byMessage().values()) {
            (outcome == Outcome.OK ? acked : stale).increment();
        }
        return true;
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

    record Load(String name, int publishers, int batch, int preload) {}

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
                    "\n    {\"name\":\"%s\",\"pass\":%b,\"chunk\":%d,\"publishers\":%d,\"publishBatch\":%d,"
                            + "\"inPerSecond\":%.3f,\"outPerSecond\":%.3f,\"errors\":%d,\"stale\":%d,"
                            + "\"p50Ms\":%.4f,\"p99Ms\":%.4f,\"maxMs\":%.4f,"
                            + "\"backlogStart\":%d,\"backlogEnd\":%d,\"published\":%d,\"acked\":%d,"
                            + "\"errorMessages\":%s,\"failures\":%s}",
                    BenchmarkMain.escape(load.name()),
                    pass(),
                    CHUNK_SIZE,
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
