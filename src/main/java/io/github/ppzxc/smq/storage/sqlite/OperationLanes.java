package io.github.ppzxc.smq.storage.sqlite;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.SequencedSet;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;

final class OperationLanes {

    private final ReentrantLock running = new ReentrantLock();
    private final Consumer<Operation<?>> runGroup;

    private final Object monitor = new Object();
    private final SequencedSet<Operation<?>> publishes = new LinkedHashSet<>();
    private final SequencedSet<Operation<?>> others = new LinkedHashSet<>();
    private boolean publishOwed;

    OperationLanes(final Consumer<Operation<?>> runGroup) {
        this.runGroup = runGroup;
    }

    boolean runningOnCurrentThread() {
        return running.isHeldByCurrentThread();
    }

    <T> T submit(final Operation<T> operation) throws InterruptedException {
        final Deadline deadline;
        final long expiry;
        deadline = operation.deadline();
        if (deadline.bounded() && Thread.interrupted()) {
            throw new InterruptedException();
        }
        expiry = System.nanoTime() + deadline.lockWaitNanos();
        add(operation);
        if (awaitDone(operation, deadline.bounded(), expiry)) {
            Thread.currentThread().interrupt();
        }
        return operation.result();
    }

    private boolean awaitDone(final Operation<?> operation, final boolean bounded, final long expiry)
            throws InterruptedException {
        boolean cancellable;
        boolean interrupted;
        cancellable = bounded;
        interrupted = false;
        while (!operation.isDone()) {
            if (mayLead(operation) && running.tryLock()) {
                runGroupAndUnlock(operation);
            } else if (cancellable) {
                cancellable = parkUntil(expiry);
                interrupted = Thread.interrupted();
                if (interrupted || !cancellable) {
                    cancelUnlessClaimed(operation, interrupted);
                    cancellable = false;
                }
            } else {
                LockSupport.park(this);
                interrupted |= Thread.interrupted();
            }
        }
        return interrupted;
    }

    private boolean mayLead(final Operation<?> operation) {
        final Operation<?> next;
        synchronized (monitor) {
            next = next();
        }
        if (next == null || next.equals(operation)) {
            return true;
        }
        return switch (next.kind()) {
            case WRITE, READ -> true;
            case PUBLISH -> !operation.deadline().bounded();
            case ALONE -> false;
        };
    }

    private @Nullable Operation<?> next() {
        final SequencedSet<Operation<?>> lane;
        lane = others.isEmpty() || (publishOwed && !publishes.isEmpty()) ? publishes : others;
        return lane.isEmpty() ? null : lane.getFirst();
    }

    boolean claimFirst(final List<Operation<?>> group, final Operation<?> leader) {
        synchronized (monitor) {
            final Operation<?> first;
            first = leader.deadline().bounded() && others.contains(leader) ? leader : next();
            if (first == null || (first.kind() == Operation.Kind.ALONE && !first.equals(leader))) {
                return false;
            }
            publishOwed = true;
            return claim(first, group);
        }
    }

    boolean claimWaiting(final List<Operation<?>> group) {
        synchronized (monitor) {
            final Operation<?> first;
            first = nextNotAlone();
            publishOwed = true;
            return first != null && claim(first, group);
        }
    }

    private @Nullable Operation<?> nextNotAlone() {
        if (!publishOwed || publishes.isEmpty()) {
            for (final Operation<?> operation : others) {
                if (operation.kind() != Operation.Kind.ALONE) {
                    return operation;
                }
            }
        }
        return publishes.isEmpty() ? null : publishes.getFirst();
    }

    boolean claimNext(final List<Operation<?>> group, final boolean othersAllowed, final boolean publishAllowed) {
        synchronized (monitor) {
            if (!others.isEmpty() && others.getFirst().kind() == Operation.Kind.ALONE) {
                return false;
            }
            if (othersAllowed && !others.isEmpty()) {
                return claim(others.getFirst(), group);
            }
            return publishAllowed && !publishes.isEmpty() && claim(publishes.getFirst(), group);
        }
    }

    private boolean claim(final Operation<?> operation, final List<Operation<?>> group) {
        if (operation.kind() == Operation.Kind.PUBLISH) {
            publishOwed = false;
        }
        group.add(operation);
        return laneOf(operation).remove(operation);
    }

    private void runGroupAndUnlock(final Operation<?> own) {
        boolean finished;
        finished = false;
        try {
            if (!own.isDone()) {
                runGroup.accept(own);
            }
            finished = true;
        } finally {
            if (!finished) {
                remove(own);
            }
            running.unlock();
            wakeNext();
        }
    }

    private boolean parkUntil(final long expiry) {
        final long remaining;
        remaining = expiry - System.nanoTime();
        if (remaining <= 0) {
            return false;
        }
        LockSupport.parkNanos(this, remaining);
        return true;
    }

    private void cancelUnlessClaimed(final Operation<?> operation, final boolean interrupted)
            throws InterruptedException {
        if (!remove(operation)) {
            return;
        }
        wakeNext();
        if (interrupted) {
            throw new InterruptedException();
        }
        throw new Deadline.Expired();
    }

    private void add(final Operation<?> operation) {
        synchronized (monitor) {
            laneOf(operation).add(operation);
        }
    }

    private boolean remove(final Operation<?> operation) {
        synchronized (monitor) {
            return laneOf(operation).remove(operation);
        }
    }

    private void wakeNext() {
        synchronized (monitor) {
            final Operation<?> next;
            next = next();
            if (next != null) {
                next.wake();
            }
        }
    }

    private SequencedSet<Operation<?>> laneOf(final Operation<?> operation) {
        return operation.kind() == Operation.Kind.PUBLISH ? publishes : others;
    }
}
