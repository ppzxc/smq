package io.github.ppzxc.smq;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

class ReadmeQuickStartTest {
    @TempDir
    Path dir;

    @Test
    @Timeout(60L)
    void quickStartCompilesAndRuns() throws IOException, InterruptedException {
        final String readme;
        final int start;
        final List<String> problems;
        readme = Files.readString(Path.of("README.md"));
        start = readme.indexOf("```java\n");
        problems = new ArrayList<>();
        if (start < 0) {
            problems.add("README must contain a Java quick start");
        } else {
            runQuickStart(readme, start, problems);
        }
        assertTrue(problems.isEmpty(), () -> String.join("\n", problems));
    }

    private void runQuickStart(final String readme, final int start, final List<String> problems)
            throws IOException, InterruptedException {
        final int end;
        final Path source;
        final Process process;
        final String output;
        end = readme.indexOf("\n```", start);
        if (end <= start) {
            problems.add("README Java quick start must be closed");
            return;
        }
        source = dir.resolve("QuickStart.java");
        Files.writeString(source, readme.substring(start + "```java\n".length(), end) + "\n");
        process = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "--enable-native-access=ALL-UNNAMED",
                        "-cp",
                        System.getProperty("java.class.path"),
                        source.toString())
                .directory(dir.toFile())
                .redirectErrorStream(true)
                .start();
        output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (!process.waitFor(30L, TimeUnit.SECONDS)) {
            problems.add("Quick start must finish promptly");
        } else {
            if (process.exitValue() != 0) {
                problems.add("Quick start exited " + process.exitValue() + ": " + output);
            }
            if (!output.contains("hello")) {
                problems.add("Quick start output must contain hello: " + output);
            }
        }
    }
}
