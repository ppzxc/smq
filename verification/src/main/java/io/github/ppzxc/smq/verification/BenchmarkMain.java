package io.github.ppzxc.smq.verification;

import io.github.ppzxc.smq.Chunk;
import io.github.ppzxc.smq.Durability;
import io.github.ppzxc.smq.Outcome;
import io.github.ppzxc.smq.Outcomes;
import io.github.ppzxc.smq.OutgoingMessage;
import io.github.ppzxc.smq.Queue;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.Smq;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

public final class BenchmarkMain {

    private static final PrintStream OUT =
            new PrintStream(new FileOutputStream(FileDescriptor.out), true, StandardCharsets.UTF_8);
    private static final byte[] PAYLOAD = payload();

    private BenchmarkMain() {}

    static void main(final String[] args) throws Exception {
        if (args.length != 3) {
            throw new IllegalArgumentException("usage: BenchmarkMain <measureSeconds> <reportPath> <dataDir>");
        }
        final int measureSeconds;
        measureSeconds = Integer.parseInt(args[0]);
        if (measureSeconds < 1) {
            throw new IllegalArgumentException("measureSeconds must be >= 1");
        }
        final Path reportPath;
        reportPath = Path.of(args[1]);
        final Path dataDir;
        dataDir = Path.of(args[2]);
        final Run run;
        run = new Run(measureSeconds, reportPath, dataDir);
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
        private final int measureSeconds;
        private final Path reportPath;
        private final Path dataDir;
        private Path runDir;
        private final List<Scenario> scenarios = new ArrayList<>();
        private long errors;

        private Run(final int measureSeconds, final Path reportPath, final Path dataDir) {
            this.measureSeconds = measureSeconds;
            this.reportPath = reportPath;
            this.dataDir = dataDir;
        }

        private boolean execute() throws Exception {
            Files.createDirectories(dataDir);
            runDir = Files.createTempDirectory(dataDir, "run-");
            final Path memoryDir;
            memoryDir = runDir.resolve("memory");
            final Path crashOne;
            crashOne = runDir.resolve("process-crash-chunk-1");
            final Path crashHundred;
            crashHundred = runDir.resolve("process-crash-chunk-100");
            final Path powerHundred;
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
                throws IOException, InterruptedException {
            final List<Long> latencies;
            latencies = new ArrayList<>();
            long scenarioErrors = 0L;
            long cycles = 0L;
            long messages = 0L;
            final long elapsedNanos;
            final List<String> errorMessages;
            errorMessages = new ArrayList<>();
            try (Smq smq = opener.get()) {
                final Queue queue;
                queue = smq.declare("bench", QueueOptions.defaults());
                final long warmupEnd;
                warmupEnd = System.nanoTime() + TimeUnit.SECONDS.toNanos(1L);
                while (System.nanoTime() < warmupEnd) {
                    cycle(queue, chunkSize);
                }
                final long started;
                started = System.nanoTime();
                final long end;
                end = started + TimeUnit.SECONDS.toNanos(seconds);
                while (System.nanoTime() < end) {
                    final long start;
                    start = System.nanoTime();
                    try {
                        cycle(queue, chunkSize);
                        latencies.add(System.nanoTime() - start);
                        cycles++;
                        messages += chunkSize;
                    } catch (Throwable error) {
                        scenarioErrors++;
                        if (errorMessages.size() < 5) {
                            errorMessages.add(String.valueOf(error));
                        }
                    }
                }
                elapsedNanos = System.nanoTime() - started;
            }
            errors += scenarioErrors;
            final double messagesPerSecond;
            messagesPerSecond = messages * 1_000_000_000.0 / Math.max(1L, elapsedNanos);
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
            final StringBuilder json;
            json = new StringBuilder();
            json.append("{\n");
            json.append("  \"kind\": \"benchmark\",\n");
            json.append("  \"measureSeconds\": ").append(measureSeconds).append(",\n");
            json.append("  \"environment\": {\n");
            json.append("    \"availableProcessors\": ")
                    .append(Runtime.getRuntime().availableProcessors())
                    .append(",\n");
            json.append("    \"os\": \"").append(escape(System.getProperty("os.name"))).append("\",\n");
            json.append("    \"osVersion\": \"").append(escape(System.getProperty("os.version"))).append("\",\n");
            json.append("    \"arch\": \"").append(escape(System.getProperty("os.arch"))).append("\",\n");
            json.append("    \"javaVersion\": \"").append(escape(System.getProperty("java.version"))).append("\",\n");
            json.append("    \"javaVendor\": \"").append(escape(System.getProperty("java.vendor"))).append("\",\n");
            json.append("    \"fileStoreType\": \"").append(escape(fileStoreType())).append("\",\n");
            json.append("    \"note\": \"Single-host baseline; compare runs on the same host and settings.\"\n");
            json.append("  },\n");
            json.append("  \"errors\": ").append(errors).append(",\n");
            json.append("  \"scenarios\": [");
            for (int i = 0; i < scenarios.size(); i++) {
                final Scenario scenario;
                scenario = scenarios.get(i);
                if (i > 0) {
                    json.append(',');
                }
                json.append("\n    {");
                json.append("\"name\":\"").append(escape(scenario.name())).append("\",");
                json.append("\"chunk\":").append(scenario.chunk()).append(',');
                json.append("\"durability\":\"").append(escape(scenario.durability())).append("\",");
                json.append("\"cycles\":").append(scenario.cycles()).append(',');
                json.append("\"messagesPerSecond\":")
                        .append(String.format(Locale.ROOT, "%.3f", scenario.messagesPerSecond()))
                        .append(',');
                json.append("\"errors\":").append(scenario.errors()).append(',');
                json.append("\"p50Ms\":")
                        .append(String.format(Locale.ROOT, "%.4f", scenario.p50Ms()))
                        .append(',');
                json.append("\"p95Ms\":")
                        .append(String.format(Locale.ROOT, "%.4f", scenario.p95Ms()))
                        .append(',');
                json.append("\"p99Ms\":")
                        .append(String.format(Locale.ROOT, "%.4f", scenario.p99Ms()))
                        .append(',');
                json.append("\"maxMs\":")
                        .append(String.format(Locale.ROOT, "%.4f", scenario.maxMs()))
                        .append(',');
                json.append("\"errorMessages\":");
                appendStringArray(json, scenario.errorMessages());
                json.append('}');
            }
            if (!scenarios.isEmpty()) {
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

        private void printSummary() {
            for (final Scenario scenario : scenarios) {
                OUT.printf(
                        Locale.ROOT,
                        "%-34s msgs/s=%12.2f cycles=%d errors=%d p50=%.3fms p99=%.3fms max=%.3fms%n",
                        scenario.name(),
                        scenario.messagesPerSecond(),
                        scenario.cycles(),
                        scenario.errors(),
                        scenario.p50Ms(),
                        scenario.p99Ms(),
                        scenario.maxMs()).flush();
            }
        }

        private String fileStoreType() {
            try {
                return Files.getFileStore(dataDir).type();
            } catch (IOException error) {
                return "unknown";
            }
        }

        private void cleanup() throws IOException {
            if (runDir != null) {
                deleteTree(runDir);
            }
        }
    }

    private static void deleteTree(final Path directory) throws IOException {
        if (!Files.exists(directory)) {
            return;
        }
        try (java.util.stream.Stream<Path> paths = Files.walk(directory)) {
            final List<Path> ordered;
            ordered = paths.sorted(java.util.Comparator.reverseOrder()).toList();
            for (final Path path : ordered) {
                Files.delete(path);
            }
        }
    }

    private static void cycle(final Queue queue, final int chunkSize) throws InterruptedException {
        final List<OutgoingMessage> batch;
        batch = new ArrayList<>(chunkSize);
        for (int i = 0; i < chunkSize; i++) {
            batch.add(OutgoingMessage.of(PAYLOAD));
        }
        queue.publish(batch);
        final Chunk chunk;
        chunk = queue.pull(chunkSize, Duration.ZERO);
        if (chunk.messages().size() != chunkSize) {
            throw new IllegalStateException("pulled " + chunk.messages().size() + " of " + chunkSize);
        }
        final Outcomes outcomes;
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
        if (values.isEmpty()) {
            return 0.0;
        }
        final List<Long> sorted;
        sorted = new ArrayList<>(values);
        Collections.sort(sorted);
        int index;
        index = (int) Math.ceil(percentile / 100.0 * sorted.size()) - 1;
        index = Math.clamp(index, 0, sorted.size() - 1);
        return sorted.get(index) / 1_000_000.0;
    }

    private static double maxMillis(final List<Long> values) {
        long max = 0L;
        for (final Long value : values) {
            if (value > max) {
                max = value;
            }
        }
        return max / 1_000_000.0;
    }

    private static void appendStringArray(final StringBuilder json, final List<String> values) {
        json.append('[');
        for (int i = 0; i < values.size(); i++) {
            if (i > 0) {
                json.append(", ");
            }
            json.append('"').append(escape(values.get(i))).append('"');
        }
        json.append(']');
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
