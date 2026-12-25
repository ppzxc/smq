package io.github.ppzxc.smq;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.sqlite.JDBC;

class ConsumerCompilationTest {
    @TempDir
    Path dir;

    @Test
    void classpathConsumerSeesJSpecify() throws IOException {
        final Path sourceDir;
        final Path classes;
        final String classpath;
        final CompileResult result;
        sourceDir = this.dir.resolve("classpath/consumer");
        classes = this.dir.resolve("classpath-classes");
        Files.createDirectories(sourceDir);
        Files.createDirectories(classes);
        writeConsumer(sourceDir);
        classpath = joinClasspath(codeSource(Smq.class), consumerApiClasspath());
        result = compile(List.of(
                "--release",
                "25",
                "-cp",
                classpath,
                "-d",
                classes.toString(),
                sourceDir.resolve("Consumer.java").toString()));
        assertEquals(0, result.code(), () -> "exit=" + result.code() + "\n" + result.output());
    }

    @Test
    void moduleConsumerSeesTransitiveJSpecify() throws IOException {
        final Path moduleDir;
        final Path sourceDir;
        final Path classes;
        final String modulePath;
        final CompileResult result;
        moduleDir = this.dir.resolve("module");
        sourceDir = moduleDir.resolve("consumer");
        classes = this.dir.resolve("module-classes");
        Files.createDirectories(sourceDir);
        Files.createDirectories(classes);
        Files.writeString(moduleDir.resolve("module-info.java"), "module consumer { requires io.github.ppzxc.smq; }");
        writeConsumer(sourceDir);
        modulePath = joinClasspath(codeSource(Smq.class), codeSource(JDBC.class), consumerApiClasspath());
        result = compile(List.of(
                "--release",
                "25",
                "--module-path",
                modulePath,
                "-d",
                classes.toString(),
                moduleDir.resolve("module-info.java").toString(),
                sourceDir.resolve("Consumer.java").toString()));
        assertEquals(0, result.code(), () -> "exit=" + result.code() + "\n" + result.output());
    }

    private static void writeConsumer(final Path sourceDir) throws IOException {
        Files.writeString(sourceDir.resolve("Consumer.java"), """
                package consumer;

                import io.github.ppzxc.smq.OutgoingMessage;
                import org.jspecify.annotations.Nullable;

                public class Consumer {
                    public @Nullable String nullable() {
                        return null;
                    }

                    public OutgoingMessage message() {
                        return OutgoingMessage.of(new byte[] {1});
                    }
                }
                """);
    }

    private static String consumerApiClasspath() {
        return System.getProperty("smq.consumer.api.classpath", "");
    }

    private static String joinClasspath(final String... entries) {
        final StringBuilder result;
        result = new StringBuilder();
        for (final String entry : entries) {
            if (entry.isEmpty()) {
                continue;
            }
            if (result.length() > 0) {
                result.append(File.pathSeparator);
            }
            result.append(entry);
        }
        return result.toString();
    }

    private static String codeSource(final Class<?> type) {
        try {
            return Path.of(type.getProtectionDomain()
                            .getCodeSource()
                            .getLocation()
                            .toURI())
                    .toString();
        } catch (final URISyntaxException e) {
            throw new IllegalStateException("Invalid code source URI for " + type.getName(), e);
        }
    }

    private static CompileResult compile(final List<String> arguments) {
        final JavaCompiler compiler;
        final ByteArrayOutputStream output;
        final int code;
        compiler = ToolProvider.getSystemJavaCompiler();
        output = new ByteArrayOutputStream();
        if (compiler == null) {
            return new CompileResult(-1, "No system Java compiler");
        }
        code = compiler.run(null, output, output, arguments.toArray(String[]::new));
        return new CompileResult(code, output.toString(StandardCharsets.UTF_8));
    }

    private record CompileResult(int code, String output) {}
}
