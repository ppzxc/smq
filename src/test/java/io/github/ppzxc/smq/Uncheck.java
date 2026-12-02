package io.github.ppzxc.smq;

import java.util.concurrent.CountDownLatch;

public final class Uncheck {
    private Uncheck() {}

    public static void await(final CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
