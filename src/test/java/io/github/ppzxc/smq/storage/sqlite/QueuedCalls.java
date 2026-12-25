package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.Uncheck;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.function.Consumer;

final class QueuedCalls {

    private final CountDownLatch open = new CountDownLatch(1);
    private final List<Call<?>> calls = new ArrayList<>();

    private QueuedCalls() {}

    static QueuedCalls behind(final Consumer<Runnable> holder) throws InterruptedException {
        final QueuedCalls queued;
        final CountDownLatch held;
        queued = new QueuedCalls();
        held = new CountDownLatch(1);
        queued.start(() -> {
            holder.accept(() -> {
                held.countDown();
                Uncheck.await(queued.open);
            });
            return true;
        });
        held.await();
        return queued;
    }

    <T> Call<T> add(final Callable<T> action) throws InterruptedException {
        final Call<T> call;
        call = start(action);
        call.awaitAnyOf(EnumSet.of(Thread.State.WAITING, Thread.State.TIMED_WAITING, Thread.State.TERMINATED));
        return call;
    }

    void open() {
        open.countDown();
    }

    void finish() throws InterruptedException {
        open();
        for (final Call<?> call : calls) {
            call.thread().join();
        }
    }

    private <T> Call<T> start(final Callable<T> action) {
        final FutureTask<T> task;
        final Call<T> call;
        task = new FutureTask<>(action);
        call = new Call<>(Thread.ofPlatform().daemon().start(task), task);
        calls.add(call);
        return call;
    }

    record Call<T>(Thread thread, FutureTask<T> task) {

        void awaitUntimedWait() throws InterruptedException {
            awaitAnyOf(EnumSet.of(Thread.State.WAITING, Thread.State.TERMINATED));
        }

        private void awaitAnyOf(final Set<Thread.State> states) throws InterruptedException {
            while (!states.contains(thread.getState())) {
                if (Thread.interrupted()) {
                    throw new InterruptedException();
                }
                Thread.onSpinWait();
            }
        }

        Object outcome() throws InterruptedException {
            try {
                return Objects.requireNonNull(task.get());
            } catch (ExecutionException e) {
                return Objects.requireNonNull(e.getCause());
            }
        }
    }
}
