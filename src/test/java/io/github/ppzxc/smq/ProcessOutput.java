package io.github.ppzxc.smq;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

final class ProcessOutput {

    private ProcessOutput() {}

    static void writeLine(final OutputStream out, final String line) throws IOException {
        Objects.requireNonNull(out, "out");
        Objects.requireNonNull(line, "line");
        out.write((line + System.lineSeparator()).getBytes(StandardCharsets.UTF_8));
        out.flush();
    }
}
