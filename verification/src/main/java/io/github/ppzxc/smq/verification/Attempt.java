package io.github.ppzxc.smq.verification;

import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;

final class Attempt {

    private Attempt() {}

    static Optional<Throwable> failureOf(final Callable<?> action) {
        final FutureTask<?> task;
        task = new FutureTask<>(action);
        task.run();
        return task.state() == Future.State.FAILED ? Optional.of(task.exceptionNow()) : Optional.empty();
    }
}
