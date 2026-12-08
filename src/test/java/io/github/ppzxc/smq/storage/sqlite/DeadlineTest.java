package io.github.ppzxc.smq.storage.sqlite;

import java.time.Duration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class DeadlineTest {

    @Test
    void afterClampsOverflowingDurationToHalfMaxLong() {
        final long wait;
        wait = Deadline.after(Duration.ofDays(365_000L), Duration.ZERO).lockWaitNanos();
        Assertions.assertTrue(
                wait > 0L && wait <= Long.MAX_VALUE / 2L,
                "Overflowing duration should clamp to positive half Long.MAX_VALUE.");
    }

    @Test
    void afterReturnsRemainingNanosNearRequestedWait() {
        final long wait;
        wait = Deadline.after(Duration.ofSeconds(10L), Duration.ZERO).lockWaitNanos();
        Assertions.assertTrue(
                wait > Duration.ofSeconds(5L).toNanos()
                        && wait <= Duration.ofSeconds(10L).toNanos(),
                "Remaining lock wait should reflect the requested deadline.");
    }

    @Test
    void lockWaitNanosEnforcesFloorWhenDeadlineIsShorterThanFloor() {
        Assertions.assertEquals(
                Duration.ofMillis(50L).toNanos(),
                Deadline.after(Duration.ZERO, Duration.ofMillis(50L)).lockWaitNanos(),
                "Lock wait should never fall below the configured floor.");
    }

    @Test
    void unboundedDeadlineReportsNotBounded() {
        Assertions.assertFalse(Deadline.NONE.bounded(), "Deadline.NONE should not be bounded.");
    }

    @Test
    void boundedDeadlineReportsBounded() {
        Assertions.assertTrue(
                Deadline.after(Duration.ofSeconds(1L), Duration.ZERO).bounded(),
                "Deadline.after should create a bounded deadline.");
    }
}
