package io.github.ppzxc.smq.storage.sqlite;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.LongConsumer;
import org.jspecify.annotations.Nullable;

final class CheckpointFailures {

    private CheckpointFailures() {}

    static boolean isSqlOrRuntime(final Throwable failure) {
        return failure instanceof SQLException || failure instanceof RuntimeException;
    }

    static boolean isMissingFile(final Throwable failure) {
        return failure instanceof NoSuchFileException;
    }

    static boolean isIoOrRuntime(final Throwable failure) {
        return failure instanceof IOException || failure instanceof RuntimeException;
    }

    static @Nullable Long readSize(
            final TransactionExecutor.WalSizeReader reader, final Path file, final Consumer<Throwable> onIoFailure) {
        final Captured<Long> measured;
        final Throwable failure;
        measured = Captured.of(() -> reader.size(file));
        failure = measured.failure();
        if (failure == null) {
            return Objects.requireNonNull(measured.value());
        }
        if (isMissingFile(failure)) {
            return 0L;
        }
        if (isIoOrRuntime(failure)) {
            onIoFailure.accept(failure);
            return null;
        }
        Captured.rethrowUnchecked(failure);
        return null;
    }

    static void readSizeAfterRestart(
            final TransactionExecutor.WalSizeReader reader,
            final Path file,
            final long keepBytes,
            final LongConsumer onSize,
            final Consumer<Throwable> onIoFailure) {
        final Captured<Long> measured;
        final Throwable failure;
        measured = Captured.of(() -> reader.size(file));
        failure = measured.failure();
        if (failure != null) {
            if (isIoOrRuntime(failure)) {
                onIoFailure.accept(failure);
                return;
            }
            Captured.rethrowUnchecked(failure);
            return;
        }
        onSize.accept(Math.min(Objects.requireNonNull(measured.value()), keepBytes));
    }
}
