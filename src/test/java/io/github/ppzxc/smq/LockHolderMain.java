package io.github.ppzxc.smq;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Path;

public final class LockHolderMain {

    private LockHolderMain() {}

    public static void main(final String[] args) throws IOException {
        run(Path.of(args[0]), System.in, System.out);
    }

    static void run(final Path db, final InputStream in, final OutputStream out) throws IOException {
        try (Smq ignored = Smq.sqlite(db).open();
                OutputStream sink = OutputStream.nullOutputStream()) {
            ProcessOutput.writeLine(out, "READY");
            in.transferTo(sink);
        }
    }
}
