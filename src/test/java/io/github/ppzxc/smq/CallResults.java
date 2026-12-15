package io.github.ppzxc.smq;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.function.Executable;

public final class CallResults {

    private CallResults() {}

    public static Throwable captureThrowable(final Executable action) {
        return Assertions.assertThrows(Throwable.class, action);
    }

    public static void evaluate(@Nullable final Object ignored) {}

    public static void evaluatePmdArgument(@Nullable final Object ignored) {}
}
