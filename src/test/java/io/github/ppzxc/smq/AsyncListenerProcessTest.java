package io.github.ppzxc.smq;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

class AsyncListenerProcessTest {

    @TempDir
    Path dir;

    @Test
    @Timeout(60L)
    @DisplayName("비동기 리스너가 도는 동안에는 main이 끝나도 JVM이 남고 리스너가 멈추면 JVM이 끝난다")
    void runningAsyncListenerKeepsTheJvmAliveUntilItStops() throws IOException, InterruptedException {
        final Path out;
        final Process child;
        final boolean ended;
        out = dir.resolve("child.out");
        child = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-cp",
                        System.getProperty("java.class.path"),
                        AsyncListenerMain.class.getName())
                .redirectOutput(out.toFile())
                .redirectError(Redirect.INHERIT)
                .start();
        try {
            ended = child.waitFor(Duration.ofSeconds(30L));
        } finally {
            child.destroyForcibly();
        }
        assertEquals(
                List.of(true, List.of("HANDLED")),
                List.of(ended, Files.readAllLines(out)),
                "The JVM should handle the delayed message after main returns, and end after the listener stops.");
    }
}
