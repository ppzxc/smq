package io.github.ppzxc.smq.storage.sqlite;

import io.github.ppzxc.smq.QueueCounts;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class QueueCountersTest {

    private static final Logger COUNTERS_LOGGER = Logger.getLogger(QueueCounters.class.getName());

    @Test
    void applyLogsErrorForUnregisteredQueueId() {
        final List<LogRecord> errors;
        final Handler handler;
        final QueueCounters counters;
        final QueueCounters.Tx tx;
        errors = new ArrayList<>();
        handler = new Handler() {

            @Override
            public void publish(final LogRecord record) {
                if (record.getLevel().intValue() >= Level.SEVERE.intValue()) {
                    errors.add(record);
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        COUNTERS_LOGGER.addHandler(handler);
        try {
            counters = new QueueCounters();
            tx = counters.begin();
            tx.ready(999L, 1L);
            tx.apply();
            Assertions.assertTrue(
                    errors.size() == 1 && errors.getFirst().getMessage().contains("999"),
                    "Missing queue id should log one severe error mentioning the queue id.");
        } finally {
            COUNTERS_LOGGER.removeHandler(handler);
        }
    }

    @Test
    void applyUpdatesRegisteredQueueAfterSkippingUnregisteredId() {
        final QueueCounters counters;
        final QueueCounters.Tx tx;
        counters = new QueueCounters();
        counters.register("q", 1L, new QueueCounts(0L, 0L, 0L));
        tx = counters.begin();
        tx.ready(999L, 1L);
        tx.ready(1L, 2L);
        tx.apply();
        Assertions.assertEquals(
                new QueueCounts(2L, 0L, 0L),
                counters.get("q"),
                "Registered queue should still receive its counter delta.");
    }
}
