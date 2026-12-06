package io.github.ppzxc.smq;

import java.time.Duration;
import java.util.Objects;

public record ListenerOptions(
        int concurrency, int chunkSize, Duration retryDelay, Duration leaseDuration, ListenerObserver observer) {

    public ListenerOptions {
        if (concurrency < 1) {
            throw new IllegalArgumentException("concurrency must be >= 1: " + concurrency);
        }
        if (chunkSize < 1) {
            throw new IllegalArgumentException("chunkSize must be >= 1: " + chunkSize);
        }
        Objects.requireNonNull(retryDelay, "retryDelay");
        Validation.nonNegative(retryDelay, "retryDelay");
        Validation.positive(leaseDuration, "leaseDuration");
        Objects.requireNonNull(observer, "observer");
    }

    public ListenerOptions(final int concurrency, final int chunkSize, final Duration retryDelay) {
        this(concurrency, chunkSize, retryDelay, Duration.ofSeconds(30), ListenerObserver.ignoring());
    }

    public static ListenerOptions defaults() {
        return new ListenerOptions(1, 1, Duration.ZERO, Duration.ofSeconds(30), ListenerObserver.ignoring());
    }
}
