package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.CallResults.evaluate;
import static io.github.ppzxc.smq.nullboundary.Nulls.nullMap;
import static io.github.ppzxc.smq.nullboundary.Nulls.nullOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

class NullnessPolicyTest {
    private static final Path MAIN = Path.of("src/main/java");
    private static final Path TEST = Path.of("src/test/java");
    private static final Pattern NULLNESS_IMPORT =
            Pattern.compile("import\\s+(?:static\\s+)?([\\w.]+\\.(?:Nullable|NullMarked|NonNull|Nonnull|NotNull));");
    private static final Pattern FOREIGN_NULLNESS = Pattern.compile(
            "@(?:javax|jakarta|org\\.jetbrains|org\\.springframework|androidx|org\\.eclipse|org\\.checkerframework|lombok)"
                    + "\\.[\\w.]*(?:Nullable|NonNull|NullMarked)");

    @Test
    void everyMainPackageIsMarkedNull() throws IOException {
        final List<String> problems;
        problems = mainPackageProblems();
        assertTrue(problems.isEmpty(), () -> String.join("\n", problems));
    }

    @Test
    void onlyJSpecifyNullnessAnnotationsAreUsed() throws IOException {
        final List<String> problems;
        problems = foreignNullnessProblems();
        assertTrue(problems.isEmpty(), () -> String.join("\n", problems));
    }

    @Test
    void testNullBoundaryIsDeliberatelyUnmarked() throws IOException {
        final List<String> problems;
        problems = nullBoundaryProblems();
        assertTrue(problems.isEmpty(), () -> String.join("\n", problems));
    }

    @Test
    void publicEntryPointsRejectNullAtRuntime() {
        final List<String> problems;
        problems = nullRejectionProblems();
        assertTrue(problems.isEmpty(), () -> String.join("\n", problems));
    }

    private static List<String> mainPackageProblems() throws IOException {
        final List<String> problems;
        final Set<Path> packages;
        problems = new ArrayList<>();
        try (Stream<Path> files = Files.walk(MAIN)) {
            packages = files.filter(path -> path.toString().endsWith(".java"))
                    .filter(path -> !Path.of("module-info.java").equals(path.getFileName()))
                    .map(Path::getParent)
                    .collect(Collectors.toSet());
        }
        for (final Path pkg : packages) {
            final Path info;
            info = pkg.resolve("package-info.java");
            if (Files.notExists(info)) {
                problems.add(pkg + " has no package-info.java");
            } else if (!isNullMarked(info)) {
                problems.add(info + " is not @NullMarked");
            }
        }
        return problems;
    }

    private static boolean isNullMarked(final Path info) throws IOException {
        final String text;
        text = Files.readString(info);
        return text.contains("@org.jspecify.annotations.NullMarked") || text.contains("@NullMarked");
    }

    private static List<String> foreignNullnessProblems() throws IOException {
        final List<String> problems;
        problems = new ArrayList<>();
        for (final Path root : List.of(MAIN, TEST)) {
            final List<Path> files;
            try (Stream<Path> tree = Files.walk(root)) {
                files = tree.filter(path -> path.toString().endsWith(".java")).toList();
            }
            for (final Path file : files) {
                inspectNullnessAnnotations(file, problems);
            }
        }
        return problems;
    }

    private static void inspectNullnessAnnotations(final Path file, final List<String> problems) throws IOException {
        final String text;
        final Matcher imports;
        final Matcher qualified;
        text = Files.readString(file);
        imports = NULLNESS_IMPORT.matcher(text);
        while (imports.find()) {
            if (!imports.group(1).startsWith("org.jspecify.annotations.")) {
                problems.add(file + " imports " + imports.group(1));
            }
        }
        qualified = FOREIGN_NULLNESS.matcher(text);
        while (qualified.find()) {
            problems.add(file + " uses " + qualified.group());
        }
    }

    private static List<String> nullBoundaryProblems() throws IOException {
        final List<String> problems;
        final Path boundary;
        final Path nulls;
        final Path info;
        problems = new ArrayList<>();
        boundary = TEST.resolve("io/github/ppzxc/smq/nullboundary");
        nulls = boundary.resolve("Nulls.java");
        info = boundary.resolve("package-info.java");
        if (!Files.isRegularFile(nulls)) {
            problems.add("The intentional null boundary must keep Nulls.java");
        }
        if (Files.isRegularFile(info) && isNullMarked(info)) {
            problems.add("The intentional null boundary package must stay unmarked");
        }
        if (Files.isRegularFile(nulls) && Files.readString(nulls).contains("@NullMarked")) {
            problems.add("Nulls.java must stay outside NullAway's marked scope");
        }
        return problems;
    }

    private static List<String> nullRejectionProblems() {
        final List<String> problems;
        problems = new ArrayList<>();
        expectNull(problems, "Smq.sqlite(null)", NullPointerException.class, () -> Smq.sqlite(nullOf(Path.class)));
        expectNull(
                problems,
                "Smq.inMemory().clock(null)",
                NullPointerException.class,
                () -> Smq.inMemory().clock(nullOf(InstantSource.class)));
        expectNull(
                problems,
                "Smq.inMemory().leaseDuration(null)",
                IllegalArgumentException.class,
                () -> Smq.inMemory().leaseDuration(nullOf(Duration.class)));
        expectNull(
                problems,
                "SqliteBuilder.lockWaitFloor(null)",
                NullPointerException.class,
                () -> Smq.sqlite(Path.of("unused.db")).lockWaitFloor(nullOf(Duration.class)));
        expectNull(
                problems,
                "OutgoingMessage payload",
                NullPointerException.class,
                () -> new OutgoingMessage(nullOf(Payload.class), Map.of()));
        expectNull(
                problems,
                "OutgoingMessage headers",
                NullPointerException.class,
                () -> new OutgoingMessage(Payload.empty(), nullMap()));
        expectNull(
                problems,
                "OutgoingMessage delay",
                IllegalArgumentException.class,
                () -> new OutgoingMessage(Payload.empty(), Map.of(), nullOf(Duration.class)));
        expectNull(
                problems,
                "Message id",
                NullPointerException.class,
                () -> new Message(nullOf(MessageId.class), Payload.empty(), Map.of(), 0, Instant.now()));
        expectNull(
                problems,
                "ListenerOptions retryDelay",
                NullPointerException.class,
                () -> new ListenerOptions(1, 1, nullOf(Duration.class)));
        expectNull(
                problems,
                "QueueOptions.deadLetterQueue(null)",
                IllegalArgumentException.class,
                () -> evaluate(QueueOptions.defaults().deadLetterQueue(nullOf(String.class))));
        expectNull(
                problems,
                "QueueOptions.maxDeliveries(null)",
                IllegalArgumentException.class,
                () -> evaluate(QueueOptions.defaults().maxDeliveries(1, nullOf(String.class))));
        try (Smq smq = Smq.inMemory().open()) {
            final Queue queue;
            queue = smq.declare("q", QueueOptions.defaults());
            expectNull(
                    problems,
                    "Smq.declare(null)",
                    IllegalArgumentException.class,
                    () -> smq.declare(nullOf(String.class), QueueOptions.defaults()));
            expectNull(
                    problems,
                    "Smq.declare(null options)",
                    NullPointerException.class,
                    () -> smq.declare("q", nullOf(QueueOptions.class)));
            expectNull(
                    problems, "Smq.queue(null)", IllegalArgumentException.class, () -> smq.queue(nullOf(String.class)));
            expectNull(
                    problems,
                    "Smq.alter(null)",
                    IllegalArgumentException.class,
                    () -> smq.alter(nullOf(String.class), QueueOptions.defaults()));
            expectNull(
                    problems,
                    "Smq.alter(null options)",
                    NullPointerException.class,
                    () -> smq.alter("q", nullOf(QueueOptions.class)));
            expectNull(
                    problems,
                    "Smq.delete(null)",
                    IllegalArgumentException.class,
                    () -> smq.delete(nullOf(String.class)));
            expectNull(
                    problems, "Smq.snapshot(null)", NullPointerException.class, () -> smq.snapshot(nullOf(Path.class)));
            expectNull(
                    problems,
                    "Queue.publish(null message)",
                    NullPointerException.class,
                    () -> queue.publish(nullOf(OutgoingMessage.class)));
            expectNull(
                    problems,
                    "Queue.settle(null)",
                    NullPointerException.class,
                    () -> queue.settle(nullOf(Settlement.class)));
            expectNull(
                    problems,
                    "Queue.extend(null)",
                    NullPointerException.class,
                    () -> queue.extend(nullOf(Chunk.class), Duration.ofSeconds(1)));
            expectNull(
                    problems,
                    "Queue.listen(null options)",
                    NullPointerException.class,
                    () -> queue.listen(nullOf(ListenerOptions.class), message -> {}));
            expectNull(
                    problems,
                    "Queue.listen(null handler)",
                    NullPointerException.class,
                    () -> queue.listen(ListenerOptions.defaults(), nullOf(MessageHandler.class)));
        }
        return problems;
    }

    private static void expectNull(
            final List<String> problems,
            final String label,
            final Class<? extends Throwable> expected,
            final Runnable action) {
        try {
            assertThrows(expected, action::run);
        } catch (final AssertionError e) {
            problems.add(label + ": " + e.getMessage());
        }
    }
}
