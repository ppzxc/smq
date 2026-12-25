package io.github.ppzxc.smq;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public final class LockProbeMain {

    private LockProbeMain() {}

    public static void main(final String[] args) throws IOException {
        try (FileChannel channel = FileChannel.open(Path.of(args[0]), StandardOpenOption.WRITE);
                FileLock lock = channel.tryLock()) {
            ProcessOutput.writeLine(System.out, lock == null ? "HELD" : "FREE");
        }
    }
}
