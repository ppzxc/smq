package io.github.ppzxc.smq;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ListenerLogs extends Handler implements AutoCloseable {

    private static final Logger LOGGER = Logger.getLogger(QueueListener.class.getName());

    private final List<LogRecord> records = new CopyOnWriteArrayList<>();
    private final CountDownLatch firstError = new CountDownLatch(1);

    static ListenerLogs capture() {
        final ListenerLogs logs;
        logs = new ListenerLogs();
        LOGGER.addHandler(logs);
        return logs;
    }

    List<LogRecord> warnings() {
        return at(Level.WARNING);
    }

    List<LogRecord> errors() {
        return at(Level.SEVERE);
    }

    void awaitError() {
        QueueListenerTest.await(firstError);
    }

    private List<LogRecord> at(final Level level) {
        return records.stream().filter(entry -> entry.getLevel().equals(level)).toList();
    }

    @Override
    public void publish(final LogRecord entry) {
        records.add(entry);
        if (entry.getLevel().equals(Level.SEVERE)) {
            firstError.countDown();
        }
    }

    @Override
    public void flush() {}

    @Override
    public void close() {
        LOGGER.removeHandler(this);
    }
}
