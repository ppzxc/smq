package io.github.ppzxc.smq.storage.sqlite;

import java.io.Serial;
import java.time.Duration;

final class Deadline {

    static final Deadline NONE = new Deadline(0, 0, false);

    static final Duration DEFAULT_LOCK_WAIT_FLOOR = Duration.ofMillis(100);

    private final long nanos;
    private final long floorNanos;
    private final boolean bounded;

    static final class Expired extends RuntimeException {
        @Serial
        private static final long serialVersionUID = -150000089629222547L;

        Expired() {
            super(null, null, false, false);
        }
    }

    static final class Interrupted extends RuntimeException {
        @Serial
        private static final long serialVersionUID = -2921287259853841233L;

        Interrupted(final InterruptedException cause) {
            super(cause);
        }
    }

    private Deadline(final long nanos, final long floorNanos, final boolean bounded) {
        this.nanos = nanos;
        this.floorNanos = floorNanos;
        this.bounded = bounded;
    }

    static Deadline after(final Duration wait, final Duration lockWaitFloor) {
        final long now;
        now = System.nanoTime();
        return new Deadline(now + saturated(wait), saturated(lockWaitFloor), true);
    }

    private static long saturated(final Duration d) {
        return d.compareTo(Duration.ofNanos(Long.MAX_VALUE / 2)) > 0 ? Long.MAX_VALUE / 2 : d.toNanos();
    }

    boolean bounded() {
        return bounded;
    }

    long lockWaitNanos() {
        return Math.max(floorNanos, nanos - System.nanoTime());
    }
}
