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
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.PrintStream;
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
import java.util.stream.Stream;

public final class SoakMain {

    private static final PrintStream OUT =
            new PrintStream(new FileOutputStream(FileDescriptor.out), true, StandardCharsets.UTF_8);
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

    static void main(final String[] args) throws Exception {
        if (args.length != 3) {
            throw new IllegalArgumentException("usage: SoakMain <durationSeconds> <reportPath> <dataDir>");
        }
        final int durationSeconds;
        durationSeconds = Integer.parseInt(args[0]);
        if (durationSeconds < 1) {
            throw new IllegalArgumentException("durationSeconds must be >= 1");
        }
        final Run run;
        run = new Run(durationSeconds, Path.of(args[1]), Path.of(args[2]));
        final boolean pass;
        try {
            pass = run.execute();
        } finally {
            run.cleanup();
        }
        if (!pass) {
            System.exit(1);
        }
    }

    private static final class Run {
        private final int durationSeconds;
        private final Path reportPath;
        private final Path dataDir;
        private Path runDir;
        private Path database;
        private final AtomicLong nextSequence = new AtomicLong();
        private final AtomicLong published = new AtomicLong();
        private final AtomicLong acked = new AtomicLong();
        private final AtomicLong rejected = new AtomicLong();
        private final AtomicLong nacked = new AtomicLong();
        private final AtomicLong expectedDead = new AtomicLong();
        private final AtomicLong stale = new AtomicLong();
        private final AtomicLong snapshotAttempts = new AtomicLong();
        private final AtomicLong snapshotCount = new AtomicLong();
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final List<String> errors = new CopyOnWriteArrayList<>();
        private final List<String> violations = new CopyOnWriteArrayList<>();
        private final List<ResourceSample> samples = new CopyOnWriteArrayList<>();
        private String integrity = "not-run";
        private long deadLettered;
        private QueueCounts finalWork = new QueueCounts(-1, -1, -1);
        private QueueCounts finalDlq = new QueueCounts(-1, -1, -1);
        private final Instant startedAt = Instant.now();
        private Instant finishedAt = startedAt;
        private long startNanos;

        private Run(final int durationSeconds, final Path reportPath, final Path dataDir) {
            this.durationSeconds = durationSeconds;
            this.reportPath = reportPath;
            this.dataDir = dataDir;
        }

        private boolean execute() throws Exception {
            Files.createDirectories(dataDir);
            runDir = Files.createTempDirectory(dataDir, "run-");
            database = runDir.resolve("smq.db");
            startNanos = System.nanoTime();
            final ScheduledExecutorService samplers;
            final ScheduledExecutorService snapshotters;
            final ExecutorService producers;
            final ExecutorService consumers;
            final List<ScheduledFuture<?>> scheduled = new ArrayList<>();
            samplers = Executors.newSingleThreadScheduledExecutor();
            snapshotters = Executors.newSingleThreadScheduledExecutor();
            producers = Executors.newFixedThreadPool(PRODUCERS);
            consumers = Executors.newFixedThreadPool(CONSUMERS);
            try (Smq smq = Smq.sqlite(database).open()) {
                final Queue work;
                final Queue dlq;
                dlq = smq.declare("work.dlq", QueueOptions.defaults());
                work = smq.declare("work", QueueOptions.defaults().maxDeliveries(MAX_DELIVERIES, "work.dlq"));
                sample();
                scheduled.add(samplers.scheduleAtFixedRate(this::sampleSafe, 1L, 1L, TimeUnit.SECONDS));
                scheduled.add(snapshotters.scheduleWithFixedDelay(
                        () -> snapshotOnce(smq), SNAPSHOT_INTERVAL_SECONDS, SNAPSHOT_INTERVAL_SECONDS, TimeUnit.SECONDS));
                for (int i = 0; i < PRODUCERS; i++) {
                    producers.execute(() -> produce(work));
                }
                for (int i = 0; i < CONSUMERS; i++) {
                    consumers.execute(() -> consume(work));
                }
                Thread.sleep(TimeUnit.SECONDS.toMillis(durationSeconds));
                running.set(false);
                shutdown(producers, 10L, "producers");
                shutdown(consumers, 30L, "consumers");
                snapshotters.shutdownNow();
                awaitTermination(snapshotters, 5L, "snapshotters");
                drain(work);
                deadLettered = drainDlq(dlq);
                finalWork = work.counts();
                finalDlq = dlq.counts();
                sample();
                samplers.shutdownNow();
                awaitTermination(samplers, 5L, "samplers");
            } catch (Throwable error) {
                fail(error);
                running.set(false);
                shutdown(producers, 10L, "producers");
                shutdown(consumers, 30L, "consumers");
                samplers.shutdownNow();
                snapshotters.shutdownNow();
            } finally {
                for (final ScheduledFuture<?> future : scheduled) {
                    future.cancel(false);
                }
                finishedAt = Instant.now();
            }
            verifyRecovered();
            evaluate();
            writeReport();
            final boolean pass;
            pass = errors.isEmpty() && violations.isEmpty();
            OUT.printf(
                    Locale.ROOT,
                    "soak pass=%s published=%d acked=%d deadLettered=%d stale=%d integrity=%s%n",
                    pass,
                    published.get(),
                    acked.get(),
                    deadLettered,
                    stale.get(),
                    integrity).flush();
            return pass;
        }

        private void produce(final Queue queue) {
            try {
                while (running.get()) {
                    final int batchSize;
                    batchSize = ThreadLocalRandom.current().nextInt(1, 9);
                    final List<OutgoingMessage> batch;
                    batch = new ArrayList<>(batchSize);
                    long expected = 0L;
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
            } catch (Throwable error) {
                fail(error);
            }
        }

        private void consume(final Queue queue) {
            try {
                while (running.get()) {
                    final Chunk chunk;
                    chunk = queue.pull(CHUNK_SIZE, Duration.ofMillis(100), LEASE);
                    if (!chunk.isEmpty()) {
                        settleByPolicy(queue, chunk);
                    }
                }
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                if (running.get()) {
                    fail(error);
                }
            } catch (Throwable error) {
                fail(error);
            }
        }

        private void drain(final Queue queue) throws InterruptedException {
            final long deadline;
            deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            int emptyPolls = 0;
            while (System.nanoTime() < deadline) {
                final Chunk chunk;
                chunk = queue.pull(CHUNK_SIZE, Duration.ofMillis(50), LEASE);
                if (!chunk.isEmpty()) {
                    emptyPolls = 0;
                    settleByPolicy(queue, chunk);
                    continue;
                }
                final QueueCounts counts;
                counts = queue.counts();
                if (counts.ready() == 0L && counts.leased() == 0L && counts.delayed() == 0L) {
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

        private long drainDlq(final Queue queue) throws InterruptedException {
            final long deadline;
            deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            long count = 0L;
            int emptyPolls = 0;
            while (System.nanoTime() < deadline) {
                final Chunk chunk;
                chunk = queue.pull(CHUNK_SIZE, Duration.ofMillis(50), LEASE);
                if (chunk.isEmpty()) {
                    final QueueCounts counts;
                    counts = queue.counts();
                    if (counts.ready() == 0L && counts.leased() == 0L && counts.delayed() == 0L) {
                        return count;
                    }
                    emptyPolls++;
                    if (emptyPolls > 100) {
                        violations.add("dead letter queue did not drain: " + counts);
                        return count;
                    }
                    continue;
                }
                emptyPolls = 0;
                count += chunk.messages().size();
                final Outcomes outcomes;
                outcomes = queue.settle(chunk.ackAll());
                recordOutcomes(outcomes, chunk.messages(), null);
            }
            violations.add("dead letter queue drain timed out");
            return count;
        }

        private void settleByPolicy(final Queue queue, final Chunk chunk) {
            final List<Message> messages;
            messages = chunk.messages();
            final Settlement.Builder builder;
            builder = chunk.settle();
            final int[] kinds;
            kinds = new int[messages.size()];
            for (int i = 0; i < messages.size(); i++) {
                final Message message;
                message = messages.get(i);
                final long bucket;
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
            final Outcomes outcomes;
            outcomes = queue.settle(builder.build());
            recordOutcomes(outcomes, messages, kinds);
        }

        private void recordOutcomes(final Outcomes outcomes, final List<Message> messages, final int[] kinds) {
            for (int i = 0; i < messages.size(); i++) {
                final Message message;
                message = messages.get(i);
                final Outcome outcome;
                outcome = outcomes.byMessage().get(message.id());
                if (outcome != Outcome.OK) {
                    stale.incrementAndGet();
                    violations.add("stale settlement for message " + message.id().value());
                    continue;
                }
                if (kinds == null) {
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
            final long attempt;
            attempt = snapshotAttempts.incrementAndGet();
            final Path target;
            target = runDir.resolve("snapshot-" + attempt + ".db");
            try {
                smq.snapshot(target);
                final String result;
                result = integrityCheck(target);
                if (!"ok".equals(result)) {
                    fail(new IllegalStateException("snapshot integrity_check returned " + result));
                    return;
                }
                snapshotCount.incrementAndGet();
            } catch (Throwable error) {
                fail(error);
            } finally {
                try {
                    Files.deleteIfExists(target);
                } catch (IOException error) {
                    fail(error);
                }
            }
        }

        private void sampleSafe() {
            try {
                sample();
            } catch (Throwable error) {
                fail(error);
            }
        }

        private void sample() {
            final long heapUsed;
            heapUsed = Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory();
            samples.add(new ResourceSample(
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos),
                    heapUsed,
                    readRss(),
                    openFileDescriptors(),
                    java.lang.management.ManagementFactory.getThreadMXBean().getThreadCount(),
                    fileSize(database),
                    fileSize(Path.of(database + "-wal"))));
        }

        private void verifyRecovered() {
            try {
                try (Smq reopened = Smq.sqlite(database).open()) {
                    finalWork = reopened.queue("work").counts();
                    finalDlq = reopened.queue("work.dlq").counts();
                }
                integrity = integrityCheck(database);
            } catch (Throwable error) {
                fail(error);
                integrity = "error";
            }
        }

        private void evaluate() {
            if (!"ok".equals(integrity)) {
                violations.add("integrity_check=" + integrity);
            }
            if (finalWork.ready() != 0L || finalWork.leased() != 0L || finalWork.delayed() != 0L) {
                violations.add("final work counts=" + finalWork);
            }
            if (finalDlq.ready() != 0L || finalDlq.leased() != 0L || finalDlq.delayed() != 0L) {
                violations.add("final dead letter counts=" + finalDlq);
            }
            if (published.get() != acked.get() + deadLettered) {
                violations.add("published=" + published.get() + " acked=" + acked.get() + " deadLettered="
                        + deadLettered);
            }
            if (deadLettered != expectedDead.get()) {
                violations.add("deadLettered=" + deadLettered + " expected=" + expectedDead.get());
            }
            if (stale.get() != 0L) {
                violations.add("stale=" + stale.get());
            }
        }

        private void writeReport() throws IOException {
            final StringBuilder json;
            json = new StringBuilder();
            final boolean pass;
            pass = errors.isEmpty() && violations.isEmpty();
            json.append("{\n");
            json.append("  \"kind\": \"soak\",\n");
            json.append("  \"pass\": ").append(pass).append(",\n");
            json.append("  \"durationSeconds\": ").append(durationSeconds).append(",\n");
            json.append("  \"startedAt\": \"").append(escape(startedAt.toString())).append("\",\n");
            json.append("  \"finishedAt\": \"").append(escape(finishedAt.toString())).append("\",\n");
            json.append("  \"published\": ").append(published.get()).append(",\n");
            json.append("  \"acked\": ").append(acked.get()).append(",\n");
            json.append("  \"rejected\": ").append(rejected.get()).append(",\n");
            json.append("  \"nacked\": ").append(nacked.get()).append(",\n");
            json.append("  \"stale\": ").append(stale.get()).append(",\n");
            json.append("  \"deadLettered\": ").append(deadLettered).append(",\n");
            json.append("  \"expectedDeadLettered\": ").append(expectedDead.get()).append(",\n");
            json.append("  \"snapshotAttempts\": ").append(snapshotAttempts.get()).append(",\n");
            json.append("  \"snapshotCount\": ").append(snapshotCount.get()).append(",\n");
            json.append("  \"integrity\": \"").append(escape(integrity)).append("\",\n");
            json.append("  \"finalWorkCounts\": ").append(countsJson(finalWork)).append(",\n");
            json.append("  \"finalDlqCounts\": ").append(countsJson(finalDlq)).append(",\n");
            json.append("  \"errors\": ").append(stringArray(errors)).append(",\n");
            json.append("  \"violations\": ").append(stringArray(violations)).append(",\n");
            json.append("  \"resourceSamples\": [");
            for (int i = 0; i < samples.size(); i++) {
                final ResourceSample sample;
                sample = samples.get(i);
                if (i > 0) {
                    json.append(',');
                }
                json.append("\n    {\"elapsedMillis\":")
                        .append(sample.elapsedMillis())
                        .append(",\"heapUsedBytes\":")
                        .append(sample.heapUsedBytes())
                        .append(",\"rssBytes\":")
                        .append(sample.rssBytes())
                        .append(",\"openFds\":")
                        .append(sample.openFds())
                        .append(",\"threads\":")
                        .append(sample.threads())
                        .append(",\"dbBytes\":")
                        .append(sample.dbBytes())
                        .append(",\"walBytes\":")
                        .append(sample.walBytes())
                        .append('}');
            }
            if (!samples.isEmpty()) {
                json.append("\n  ");
            }
            json.append("]\n");
            json.append("}\n");
            final Path parent;
            parent = reportPath.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            Files.writeString(reportPath, json.toString(), StandardCharsets.UTF_8);
        }

        private void fail(final Throwable error) {
            if (failure.compareAndSet(null, error)) {
                errors.add(String.valueOf(error));
            }
        }

        private void cleanup() throws IOException {
            if (runDir != null) {
                deleteTree(runDir);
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
        bytes = new byte[PAYLOAD_BYTES];
        Arrays.fill(bytes, (byte) ' ');
        final byte[] text;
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

    private static String stringArray(final List<String> values) {
        final StringBuilder result;
        result = new StringBuilder("[");
        for (int i = 0; i < values.size(); i++) {
            if (i > 0) {
                result.append(", ");
            }
            result.append('"').append(escape(values.get(i))).append('"');
        }
        return result.append(']').toString();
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
