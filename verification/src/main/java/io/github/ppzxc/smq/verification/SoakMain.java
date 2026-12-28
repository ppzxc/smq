package io.github.ppzxc.smq.verification;

import io.github.ppzxc.smq.Chunk;
import io.github.ppzxc.smq.Message;
import io.github.ppzxc.smq.Outcome;
import io.github.ppzxc.smq.Outcomes;
import io.github.ppzxc.smq.OutgoingMessage;
import io.github.ppzxc.smq.Queue;
import io.github.ppzxc.smq.QueueCounts;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.Settlement;
import io.github.ppzxc.smq.Smq;
import java.io.BufferedReader;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;

public final class SoakMain {

    private static final int PRODUCERS = 2;
    private static final int CONSUMERS = 2;
    private static final int CHUNK_SIZE = 32;
    private static final int MAX_DELIVERIES = 8;
    private static final int PAYLOAD_BYTES = 64;
    private static final String PREFIX = "soak-";
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final Duration NACK_DELAY = Duration.ofMillis(2);
    private static final long SNAPSHOT_INTERVAL_SECONDS = 5L;

    private SoakMain() {}

    static void main(final String[] args) throws IOException {
        final int durationSeconds;
        final Path reportPath;
        final Path dataDir;
        final Path runDir;
        final boolean pass;
        if (args.length != 3) {
            throw new IllegalArgumentException("usage: SoakMain <durationSeconds> <reportPath> <dataDir>");
        }
        durationSeconds = Integer.parseInt(args[0]);
        if (durationSeconds < 1) {
            throw new IllegalArgumentException("durationSeconds must be >= 1");
        }
        reportPath = Path.of(args[1]);
        dataDir = Path.of(args[2]);
        Files.createDirectories(dataDir);
        runDir = Files.createTempDirectory(dataDir, "run-");
        try {
            pass = new Run(durationSeconds, reportPath, runDir).execute();
        } finally {
            deleteTree(runDir);
        }
        if (!pass) {
            System.exit(1);
        }
    }

    private static final class Run {
        private final int durationSeconds;
        private final Path reportPath;
        private final Path runDir;
        private final Path database;
        private final ScheduledExecutorService samplers = Executors.newSingleThreadScheduledExecutor();
        private final ScheduledExecutorService snapshotters = Executors.newSingleThreadScheduledExecutor();
        private final ExecutorService producers = Executors.newFixedThreadPool(PRODUCERS);
        private final ExecutorService consumers = Executors.newFixedThreadPool(CONSUMERS + 1);
        private final List<ScheduledFuture<?>> scheduled = new ArrayList<>();
        private final AtomicLong nextSequence = new AtomicLong();
        private final AtomicLong published = new AtomicLong();
        private final AtomicLong acked = new AtomicLong();
        private final AtomicLong rejected = new AtomicLong();
        private final AtomicLong nacked = new AtomicLong();
        private final AtomicLong deadLettered = new AtomicLong();
        private final AtomicLong expectedDead = new AtomicLong();
        private final AtomicLong stale = new AtomicLong();
        private final AtomicLong snapshotAttempts = new AtomicLong();
        private final AtomicLong snapshotCount = new AtomicLong();
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final AtomicReference<@Nullable Throwable> failure = new AtomicReference<>();
        private final List<String> errors = new CopyOnWriteArrayList<>();
        private final List<String> violations = new CopyOnWriteArrayList<>();
        private final List<ResourceSample> samples = new CopyOnWriteArrayList<>();
        private String integrity = "not-run";
        private QueueCounts finalWork = new QueueCounts(-1, -1, -1);
        private QueueCounts finalDlq = new QueueCounts(-1, -1, -1);
        private final Instant startedAt = Instant.now();
        private Instant finishedAt = startedAt;
        private final long startNanos = System.nanoTime();

        private Run(final int durationSeconds, final Path reportPath, final Path runDir) {
            this.durationSeconds = durationSeconds;
            this.reportPath = reportPath;
            this.runDir = runDir;
            this.database = runDir.resolve("smq.db");
        }

        private boolean execute() throws IOException {
            final boolean pass;
            if (!guarded(this::runWorkload)) {
                running.set(false);
                shutdown(producers, 10L, "producers");
                shutdown(consumers, 30L, "consumers");
                samplers.shutdownNow();
                snapshotters.shutdownNow();
            }
            for (final ScheduledFuture<?> future : scheduled) {
                future.cancel(false);
            }
            finishedAt = Instant.now();
            if (!guarded(this::verifyRecovered)) {
                integrity = "error";
            }
            evaluate();
            writeReport();
            pass = errors.isEmpty() && violations.isEmpty();
            IO.print(String.format(
                    Locale.ROOT,
                    "soak pass=%s published=%d acked=%d deadLettered=%d stale=%d integrity=%s%n",
                    pass,
                    published.get(),
                    acked.get(),
                    deadLettered.get(),
                    stale.get(),
                    integrity));
            return pass;
        }

        private long runWorkload() throws InterruptedException {
            try (Smq smq = Smq.sqlite(database).open()) {
                final Queue work;
                final Queue dlq;
                dlq = smq.declare("work.dlq", QueueOptions.defaults());
                work = smq.declare("work", QueueOptions.defaults().maxDeliveries(MAX_DELIVERIES, "work.dlq"));
                sample();
                scheduled.add(samplers.scheduleAtFixedRate(
                        () -> guarded(Executors.callable(this::sample)), 1L, 1L, TimeUnit.SECONDS));
                scheduled.add(snapshotters.scheduleWithFixedDelay(
                        () -> snapshotOnce(smq),
                        SNAPSHOT_INTERVAL_SECONDS,
                        SNAPSHOT_INTERVAL_SECONDS,
                        TimeUnit.SECONDS));
                for (int i = 0; i < PRODUCERS; i++) {
                    producers.execute(() -> guarded(Executors.callable(() -> produce(work))));
                }
                for (int i = 0; i < CONSUMERS; i++) {
                    consumers.execute(() -> guarded(Executors.callable(() -> consume(work, this::settleByPolicy))));
                }
                consumers.execute(() -> guarded(Executors.callable(() -> consume(dlq, this::settleDead))));
                Thread.sleep(Duration.ofSeconds(durationSeconds));
                running.set(false);
                shutdown(producers, 10L, "producers");
                shutdown(consumers, 30L, "consumers");
                snapshotters.shutdownNow();
                awaitTermination(snapshotters, 5L, "snapshotters");
                drain(work);
                drainDlq(dlq);
                finalWork = work.counts();
                finalDlq = dlq.counts();
                sample();
                samplers.shutdownNow();
                awaitTermination(samplers, 5L, "samplers");
            }
            return deadLettered.get();
        }

        private void produce(final Queue queue) {
            while (running.get()) {
                final int batchSize;
                final List<OutgoingMessage> batch;
                long expected;
                expected = 0L;
                batchSize = ThreadLocalRandom.current().nextInt(1, 9);
                batch = new ArrayList<>(batchSize);
                for (int i = 0; i < batchSize; i++) {
                    final long sequence;
                    sequence = nextSequence.getAndIncrement();
                    batch.add(message(sequence));
                    if (Math.floorMod(sequence, 100L) >= 90L) {
                        expected++;
                    }
                }
                queue.publish(batch);
                published.addAndGet(batchSize);
                expectedDead.addAndGet(expected);
            }
        }

        private void consume(final Queue queue, final BiConsumer<Queue, Chunk> settle) {
            try {
                while (running.get()) {
                    final Chunk chunk;
                    chunk = queue.pull(CHUNK_SIZE, Duration.ofMillis(100), LEASE);
                    if (!chunk.isEmpty()) {
                        settle.accept(queue, chunk);
                    }
                }
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                if (running.get()) {
                    fail(error);
                }
            }
        }

        private void drain(final Queue queue) throws InterruptedException {
            final long deadline;
            int emptyPolls;
            emptyPolls = 0;
            deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            while (System.nanoTime() < deadline) {
                final Chunk chunk;
                final QueueCounts counts;
                chunk = queue.pull(CHUNK_SIZE, Duration.ofMillis(50), LEASE);
                if (!chunk.isEmpty()) {
                    emptyPolls = 0;
                    settleByPolicy(queue, chunk);
                    continue;
                }
                counts = queue.counts();
                if (isDrained(counts)) {
                    return;
                }
                emptyPolls++;
                if (emptyPolls > 100) {
                    violations.add("work queue did not drain: " + counts);
                    return;
                }
            }
            violations.add("work queue drain timed out");
        }

        private void drainDlq(final Queue queue) throws InterruptedException {
            final long deadline;
            int emptyPolls;
            emptyPolls = 0;
            deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (System.nanoTime() < deadline) {
                final Chunk chunk;
                chunk = queue.pull(CHUNK_SIZE, Duration.ofMillis(50), LEASE);
                if (chunk.isEmpty()) {
                    final QueueCounts counts;
                    counts = queue.counts();
                    if (isDrained(counts)) {
                        return;
                    }
                    emptyPolls++;
                    if (emptyPolls > 100) {
                        violations.add("dead letter queue did not drain: " + counts);
                        return;
                    }
                    continue;
                }
                emptyPolls = 0;
                settleDead(queue, chunk);
            }
            violations.add("dead letter queue drain timed out");
        }

        private void settleDead(final Queue queue, final Chunk chunk) {
            recordOutcomes(queue.settle(chunk.ackAll()), chunk.messages());
            deadLettered.addAndGet(chunk.messages().size());
        }

        private void settleByPolicy(final Queue queue, final Chunk chunk) {
            final List<Message> messages;
            final Settlement.Builder builder;
            final int[] kinds;
            final Outcomes outcomes;
            messages = chunk.messages();
            builder = chunk.settle();
            kinds = new int[messages.size()];
            for (int i = 0; i < messages.size(); i++) {
                final Message message;
                final long bucket;
                message = messages.get(i);
                bucket = Math.floorMod(sequenceOf(message), 100L);
                if (bucket < 90L) {
                    builder.ack(message.id());
                    kinds[i] = 0;
                } else if (bucket < 93L) {
                    builder.reject(message.id());
                    kinds[i] = 1;
                } else {
                    builder.nack(message.id(), NACK_DELAY);
                    kinds[i] = 2;
                }
            }
            outcomes = queue.settle(builder.build());
            recordOutcomes(outcomes, messages, kinds);
        }

        private void recordOutcomes(final Outcomes outcomes, final List<Message> messages, final int... kinds) {
            for (int i = 0; i < messages.size(); i++) {
                final Message message;
                final Outcome outcome;
                message = messages.get(i);
                outcome = outcomes.byMessage().get(message.id());
                if (outcome != Outcome.OK) {
                    stale.incrementAndGet();
                    violations.add("stale settlement for message " + message.id().value());
                    continue;
                }
                if (kinds.length == 0) {
                    continue;
                }
                switch (kinds[i]) {
                    case 0 -> acked.incrementAndGet();
                    case 1 -> rejected.incrementAndGet();
                    case 2 -> nacked.incrementAndGet();
                    default -> violations.add("unknown disposition kind " + kinds[i]);
                }
            }
        }

        private void snapshotOnce(final Smq smq) {
            final Path target;
            target = runDir.resolve("snapshot-" + snapshotAttempts.incrementAndGet() + ".db");
            guarded(() -> snapshotTo(smq, target));
            guarded(() -> Files.deleteIfExists(target));
        }

        private String snapshotTo(final Smq smq, final Path target) throws SQLException {
            final String result;
            smq.snapshot(target);
            result = integrityCheck(target);
            if ("ok".equals(result)) {
                snapshotCount.incrementAndGet();
            } else {
                fail(new IllegalStateException("snapshot integrity_check returned " + result));
            }
            return result;
        }

        private void sample() {
            final long heapUsed;
            heapUsed = Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory();
            samples.add(new ResourceSample(
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos),
                    heapUsed,
                    readRss(),
                    openFileDescriptors(),
                    ManagementFactory.getThreadMXBean().getThreadCount(),
                    fileSize(database),
                    fileSize(Path.of(database + "-wal"))));
        }

        private String verifyRecovered() throws SQLException {
            try (Smq reopened = Smq.sqlite(database).open()) {
                finalWork = reopened.queue("work").counts();
                finalDlq = reopened.queue("work.dlq").counts();
            }
            integrity = integrityCheck(database);
            return integrity;
        }

        private void evaluate() {
            if (!"ok".equals(integrity)) {
                violations.add("integrity_check=" + integrity);
            }
            if (!isDrained(finalWork)) {
                violations.add("final work counts=" + finalWork);
            }
            if (!isDrained(finalDlq)) {
                violations.add("final dead letter counts=" + finalDlq);
            }
            if (published.get() != acked.get() + deadLettered.get()) {
                violations.add("published=" + published.get() + " acked=" + acked.get() + " deadLettered="
                        + deadLettered.get());
            }
            if (deadLettered.get() != expectedDead.get()) {
                violations.add("deadLettered=" + deadLettered.get() + " expected=" + expectedDead.get());
            }
            if (stale.get() != 0L) {
                violations.add("stale=" + stale.get());
            }
        }

        private void writeReport() throws IOException {
            final String json;
            final Path parent;
            json = String.format(
                    Locale.ROOT,
                    """
                    {
                      "kind": "soak",
                      "pass": %b,
                      "durationSeconds": %d,
                      "startedAt": "%s",
                      "finishedAt": "%s",
                      "published": %d,
                      "acked": %d,
                      "rejected": %d,
                      "nacked": %d,
                      "stale": %d,
                      "deadLettered": %d,
                      "expectedDeadLettered": %d,
                      "snapshotAttempts": %d,
                      "snapshotCount": %d,
                      "integrity": "%s",
                      "finalWorkCounts": %s,
                      "finalDlqCounts": %s,
                      "errors": %s,
                      "violations": %s,
                      "resourceSamples": [%s]
                    }
                    """,
                    errors.isEmpty() && violations.isEmpty(),
                    durationSeconds,
                    escape(startedAt.toString()),
                    escape(finishedAt.toString()),
                    published.get(),
                    acked.get(),
                    rejected.get(),
                    nacked.get(),
                    stale.get(),
                    deadLettered.get(),
                    expectedDead.get(),
                    snapshotAttempts.get(),
                    snapshotCount.get(),
                    escape(integrity),
                    countsJson(finalWork),
                    countsJson(finalDlq),
                    stringArray(errors),
                    stringArray(violations),
                    samplesJson(samples));
            parent = reportPath.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            Files.writeString(reportPath, json, StandardCharsets.UTF_8);
        }

        private boolean guarded(final Callable<?> action) {
            final Optional<Throwable> error;
            error = Attempt.failureOf(action);
            error.ifPresent(this::fail);
            return error.isEmpty();
        }

        private void fail(final Throwable error) {
            if (failure.compareAndSet(null, error)) {
                errors.add(String.valueOf(error));
            }
        }

        private void shutdown(final ExecutorService executor, final long seconds, final String name) {
            executor.shutdown();
            try {
                if (!executor.awaitTermination(seconds, TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                    if (!executor.awaitTermination(5L, TimeUnit.SECONDS)) {
                        fail(new IllegalStateException(name + " did not terminate"));
                    }
                }
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                executor.shutdownNow();
                fail(error);
            }
        }

        private void awaitTermination(final ExecutorService executor, final long seconds, final String name) {
            try {
                if (!executor.awaitTermination(seconds, TimeUnit.SECONDS)) {
                    fail(new IllegalStateException(name + " did not terminate"));
                }
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                fail(error);
            }
        }
    }

    private static void deleteTree(final Path directory) throws IOException {
        if (!Files.exists(directory)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(directory)) {
            final List<Path> ordered;
            ordered = paths.sorted(Comparator.reverseOrder()).toList();
            for (final Path path : ordered) {
                Files.delete(path);
            }
        }
    }

    private static OutgoingMessage message(final long sequence) {
        final byte[] bytes;
        final byte[] text;
        bytes = new byte[PAYLOAD_BYTES];
        Arrays.fill(bytes, (byte) ' ');
        text = (PREFIX + sequence).getBytes(StandardCharsets.UTF_8);
        System.arraycopy(text, 0, bytes, 0, Math.min(text.length, bytes.length));
        return OutgoingMessage.of(bytes);
    }

    private static long sequenceOf(final Message message) {
        final String value;
        value = new String(message.payload().toByteArray(), StandardCharsets.UTF_8).trim();
        if (!value.startsWith(PREFIX)) {
            throw new IllegalStateException("unexpected payload: " + value);
        }
        return Long.parseLong(value.substring(PREFIX.length()));
    }

    private static String integrityCheck(final Path file) throws SQLException {
        try (Connection connection = DriverManager.getConnection("jdbc:sqlite:" + file.toAbsolutePath());
                Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery("PRAGMA integrity_check")) {
            if (!result.next()) {
                return "missing";
            }
            return result.getString(1);
        }
    }

    private static long readRss() {
        final Path status;
        status = Path.of("/proc/self/status");
        if (!Files.isReadable(status)) {
            return -1L;
        }
        try (BufferedReader reader = Files.newBufferedReader(status, StandardCharsets.UTF_8)) {
            while (true) {
                final String line;
                line = reader.readLine();
                if (line == null) {
                    break;
                }
                if (line.startsWith("VmRSS:")) {
                    final String[] parts;
                    parts = line.trim().split("\\s+");
                    if (parts.length >= 2) {
                        return Long.parseLong(parts[1]) * 1024L;
                    }
                }
            }
        } catch (IOException | NumberFormatException error) {
            return -1L;
        }
        return -1L;
    }

    private static long openFileDescriptors() {
        final Path directory;
        directory = Path.of("/proc/self/fd");
        if (!Files.isDirectory(directory)) {
            return -1L;
        }
        try (Stream<Path> entries = Files.list(directory)) {
            return entries.count();
        } catch (IOException error) {
            return -1L;
        }
    }

    private static long fileSize(final Path file) {
        try {
            return Files.exists(file) ? Files.size(file) : 0L;
        } catch (IOException error) {
            return -1L;
        }
    }

    private static String countsJson(final QueueCounts counts) {
        return "{\"ready\":" + counts.ready() + ",\"leased\":" + counts.leased() + ",\"delayed\":"
                + counts.delayed() + "}";
    }

    private static boolean isDrained(final QueueCounts counts) {
        return counts.ready() == 0L && counts.leased() == 0L && counts.delayed() == 0L;
    }

    private static String samplesJson(final List<ResourceSample> samples) {
        return samples.isEmpty()
                ? ""
                : samples.stream().map(SoakMain::sampleJson).collect(Collectors.joining(",", "", "\n  "));
    }

    private static String sampleJson(final ResourceSample sample) {
        return String.format(
                Locale.ROOT,
                "\n    {\"elapsedMillis\":%d,\"heapUsedBytes\":%d,\"rssBytes\":%d,\"openFds\":%d,"
                        + "\"threads\":%d,\"dbBytes\":%d,\"walBytes\":%d}",
                sample.elapsedMillis(),
                sample.heapUsedBytes(),
                sample.rssBytes(),
                sample.openFds(),
                sample.threads(),
                sample.dbBytes(),
                sample.walBytes());
    }

    private static String stringArray(final List<String> values) {
        return values.stream()
                .map(value -> '"' + escape(value) + '"')
                .collect(Collectors.joining(", ", "[", "]"));
    }

    private static String escape(final String value) {
        final StringBuilder result;
        result = new StringBuilder(value.length() + 16);
        for (int i = 0; i < value.length(); i++) {
            final char ch;
            ch = value.charAt(i);
            switch (ch) {
                case '\\' -> result.append("\\\\");
                case '"' -> result.append("\\\"");
                case '\n' -> result.append("\\n");
                case '\r' -> result.append("\\r");
                case '\t' -> result.append("\\t");
                default -> {
                    if (ch < 0x20) {
                        result.append(String.format(Locale.ROOT, "\\u%04x", (int) ch));
                    } else {
                        result.append(ch);
                    }
                }
            }
        }
        return result.toString();
    }

    private record ResourceSample(
            long elapsedMillis,
            long heapUsedBytes,
            long rssBytes,
            long openFds,
            long threads,
            long dbBytes,
            long walBytes) {}
}
