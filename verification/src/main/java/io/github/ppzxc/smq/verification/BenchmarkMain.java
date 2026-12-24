package io.github.ppzxc.smq.verification;

import io.github.ppzxc.smq.Chunk;
import io.github.ppzxc.smq.Durability;
import io.github.ppzxc.smq.Outcome;
import io.github.ppzxc.smq.Outcomes;
import io.github.ppzxc.smq.OutgoingMessage;
import io.github.ppzxc.smq.Queue;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.Smq;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public final class BenchmarkMain {

    private static final byte[] PAYLOAD = payload();

    private BenchmarkMain() {}

    public static void main(final String[] args) throws IOException, InterruptedException {
        final int measureSeconds;
        final Path reportPath;
        final Path dataDir;
        final Path runDir;
        final boolean pass;
        if (args.length != 3) {
            throw new IllegalArgumentException("usage: BenchmarkMain <measureSeconds> <reportPath> <dataDir>");
        }
        measureSeconds = Integer.parseInt(args[0]);
        if (measureSeconds < 1) {
            throw new IllegalArgumentException("measureSeconds must be >= 1");
        }
        reportPath = Path.of(args[1]);
        dataDir = Path.of(args[2]);
        Files.createDirectories(dataDir);
        runDir = Files.createTempDirectory(dataDir, "run-");
        try {
            pass = new Run(measureSeconds, reportPath, runDir).execute();
        } finally {
            deleteTree(runDir);
        }
        if (!pass) {
            System.exit(1);
        }
    }

    private static final class Run {
        private final int measureSeconds;
        private final Path reportPath;
        private final Path runDir;
        private final List<Scenario> scenarios = new ArrayList<>();
        private long errors;

        private Run(final int measureSeconds, final Path reportPath, final Path runDir) {
            this.measureSeconds = measureSeconds;
            this.reportPath = reportPath;
            this.runDir = runDir;
        }

        private boolean execute() throws IOException, InterruptedException {
            final Path memoryDir;
            final Path crashOne;
            final Path crashHundred;
            final Path powerHundred;
            memoryDir = runDir.resolve("memory");
            crashOne = runDir.resolve("process-crash-chunk-1");
            crashHundred = runDir.resolve("process-crash-chunk-100");
            powerHundred = runDir.resolve("power-loss-chunk-100");
            Files.createDirectories(memoryDir);
            Files.createDirectories(crashOne);
            Files.createDirectories(crashHundred);
            Files.createDirectories(powerHundred);
            scenarios.add(runScenario(
                    "memory-chunk-1",
                    1,
                    "MEMORY",
                    () -> Smq.inMemory().open(),
                    measureSeconds));
            scenarios.add(runScenario(
                    "sqlite-process-crash-chunk-1",
                    1,
                    "PROCESS_CRASH",
                    () -> Smq.sqlite(crashOne.resolve("smq.db"))
                            .durability(Durability.PROCESS_CRASH)
                            .open(),
                    measureSeconds));
            scenarios.add(runScenario(
                    "sqlite-process-crash-chunk-100",
                    100,
                    "PROCESS_CRASH",
                    () -> Smq.sqlite(crashHundred.resolve("smq.db"))
                            .durability(Durability.PROCESS_CRASH)
                            .open(),
                    measureSeconds));
            scenarios.add(runScenario(
                    "sqlite-power-loss-chunk-100",
                    100,
                    "POWER_LOSS",
                    () -> Smq.sqlite(powerHundred.resolve("smq.db"))
                            .durability(Durability.POWER_LOSS)
                            .open(),
                    measureSeconds));
            writeReport();
            printSummary();
            return errors == 0L;
        }

        private Scenario runScenario(
                final String name,
                final int chunkSize,
                final String durability,
                final Supplier<Smq> opener,
                final int seconds)
                throws InterruptedException {
            final List<Long> latencies;
            final List<String> errorMessages;
            final long elapsedNanos;
            final long cycles;
            final double messagesPerSecond;
            long scenarioErrors;
            scenarioErrors = 0L;
            latencies = new ArrayList<>();
            errorMessages = new ArrayList<>();
            try (Smq smq = opener.get()) {
                final Queue queue;
                final long warmupEnd;
                final long started;
                final long end;
                queue = smq.declare("bench", QueueOptions.defaults());
                warmupEnd = System.nanoTime() + TimeUnit.SECONDS.toNanos(1L);
                while (System.nanoTime() < warmupEnd) {
                    cycle(queue, chunkSize);
                }
                started = System.nanoTime();
                end = started + TimeUnit.SECONDS.toNanos(seconds);
                while (System.nanoTime() < end) {
                    final Optional<Throwable> failure;
                    failure = Attempt.failureOf(() -> measureUntil(end, queue, chunkSize, latencies));
                    if (failure.isPresent()) {
                        scenarioErrors++;
                        if (errorMessages.size() < 5) {
                            errorMessages.add(String.valueOf(failure.get()));
                        }
                    }
                }
                elapsedNanos = System.nanoTime() - started;
            }
            errors += scenarioErrors;
            cycles = latencies.size();
            messagesPerSecond = cycles * chunkSize * 1_000_000_000.0 / Math.max(1L, elapsedNanos);
            return new Scenario(
                    name,
                    chunkSize,
                    durability,
                    cycles,
                    messagesPerSecond,
                    scenarioErrors,
                    errorMessages,
                    percentileMillis(latencies, 50.0),
                    percentileMillis(latencies, 95.0),
                    percentileMillis(latencies, 99.0),
                    maxMillis(latencies));
        }

        private void writeReport() throws IOException {
            final String json;
            final Path parent;
            json = String.format(
                    Locale.ROOT,
                    """
                    {
                      "kind": "benchmark",
                      "measureSeconds": %d,
                      "environment": {
                        "availableProcessors": %d,
                        "os": "%s",
                        "osVersion": "%s",
                        "arch": "%s",
                        "javaVersion": "%s",
                        "javaVendor": "%s",
                        "fileStoreType": "%s",
                        "note": "Single-host baseline; compare runs on the same host and settings."
                      },
                      "errors": %d,
                      "scenarios": [%s]
                    }
                    """,
                    measureSeconds,
                    Runtime.getRuntime().availableProcessors(),
                    property("os.name"),
                    property("os.version"),
                    property("os.arch"),
                    property("java.version"),
                    property("java.vendor"),
                    escape(fileStoreType()),
                    errors,
                    scenarios.stream().map(BenchmarkMain::scenarioJson).collect(Collectors.joining(",", "", "\n  ")));
            parent = reportPath.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            Files.writeString(reportPath, json, StandardCharsets.UTF_8);
        }

        private void printSummary() {
            for (final Scenario scenario : scenarios) {
                IO.print(String.format(
                        Locale.ROOT,
                        "%-34s msgs/s=%12.2f cycles=%d errors=%d p50=%.3fms p99=%.3fms max=%.3fms%n",
                        scenario.name(),
                        scenario.messagesPerSecond(),
                        scenario.cycles(),
                        scenario.errors(),
                        scenario.p50Ms(),
                        scenario.p99Ms(),
                        scenario.maxMs()));
            }
        }

        private String fileStoreType() {
            try {
                return Files.getFileStore(runDir).type();
            } catch (IOException error) {
                return "unknown";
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

    private static int measureUntil(
            final long end, final Queue queue, final int chunkSize, final List<Long> latencies)
            throws InterruptedException {
        while (System.nanoTime() < end) {
            final long start;
            start = System.nanoTime();
            cycle(queue, chunkSize);
            latencies.add(System.nanoTime() - start);
        }
        return latencies.size();
    }

    private static void cycle(final Queue queue, final int chunkSize) throws InterruptedException {
        final List<OutgoingMessage> batch;
        final Chunk chunk;
        final Outcomes outcomes;
        batch = new ArrayList<>(chunkSize);
        for (int i = 0; i < chunkSize; i++) {
            batch.add(OutgoingMessage.of(PAYLOAD));
        }
        queue.publish(batch);
        chunk = queue.pull(chunkSize, Duration.ZERO);
        if (chunk.messages().size() != chunkSize) {
            throw new IllegalStateException("pulled " + chunk.messages().size() + " of " + chunkSize);
        }
        outcomes = queue.settle(chunk.ackAll());
        for (final Outcome outcome : outcomes.byMessage().values()) {
            if (outcome != Outcome.OK) {
                throw new IllegalStateException("settlement outcome " + outcome);
            }
        }
    }

    private static byte[] payload() {
        final byte[] bytes;
        bytes = new byte[64];
        Arrays.fill(bytes, (byte) 'b');
        return bytes;
    }

    private static double percentileMillis(final List<Long> values, final double percentile) {
        final List<Long> sorted;
        int index;
        if (values.isEmpty()) {
            return 0.0;
        }
        sorted = new ArrayList<>(values);
        Collections.sort(sorted);
        index = (int) Math.ceil(percentile / 100.0 * sorted.size()) - 1;
        index = Math.clamp(index, 0, sorted.size() - 1);
        return sorted.get(index) / 1_000_000.0;
    }

    private static double maxMillis(final List<Long> values) {
        long max;
        max = 0L;
        for (final Long value : values) {
            if (value > max) {
                max = value;
            }
        }
        return max / 1_000_000.0;
    }

    private static String scenarioJson(final Scenario scenario) {
        return String.format(
                Locale.ROOT,
                "\n    {\"name\":\"%s\",\"chunk\":%d,\"durability\":\"%s\",\"cycles\":%d,"
                        + "\"messagesPerSecond\":%.3f,\"errors\":%d,\"p50Ms\":%.4f,\"p95Ms\":%.4f,"
                        + "\"p99Ms\":%.4f,\"maxMs\":%.4f,\"errorMessages\":%s}",
                escape(scenario.name()),
                scenario.chunk(),
                escape(scenario.durability()),
                scenario.cycles(),
                scenario.messagesPerSecond(),
                scenario.errors(),
                scenario.p50Ms(),
                scenario.p95Ms(),
                scenario.p99Ms(),
                scenario.maxMs(),
                stringArray(scenario.errorMessages()));
    }

    private static String property(final String key) {
        return escape(Objects.requireNonNull(System.getProperty(key), key));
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

    private record Scenario(
            String name,
            int chunk,
            String durability,
            long cycles,
            double messagesPerSecond,
            long errors,
            List<String> errorMessages,
            double p50Ms,
            double p95Ms,
            double p99Ms,
            double maxMs) {}
}
