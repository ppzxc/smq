package io.github.ppzxc.smq;

import java.time.Duration;
import java.util.Objects;

public record ListenerOptions(
        int concurrency,
        int chunkSize,
        Duration retryDelay,
        Duration maxRetryDelay,
        Duration leaseDuration,
        ListenerObserver observer) {

    private static final int MAX_DOUBLINGS = 62;

    public ListenerOptions {
        if (concurrency < 1) {
            throw new IllegalArgumentException("concurrency must be >= 1: " + concurrency);
        }
        if (chunkSize < 1) {
            throw new IllegalArgumentException("chunkSize must be >= 1: " + chunkSize);
        }
        Objects.requireNonNull(retryDelay, "retryDelay");
        Validation.nonNegative(retryDelay, "retryDelay");
        Objects.requireNonNull(maxRetryDelay, "maxRetryDelay");
        Validation.nonNegative(maxRetryDelay, "maxRetryDelay");
        if (maxRetryDelay.compareTo(retryDelay) < 0) {
            throw new IllegalArgumentException(
                    "maxRetryDelay must not be shorter than retryDelay: " + maxRetryDelay + " < " + retryDelay);
        }
        Validation.positive(leaseDuration, "leaseDuration");
        Objects.requireNonNull(observer, "observer");
    }

    public ListenerOptions(
            final int concurrency,
            final int chunkSize,
            final Duration fixedRetryDelay,
            final Duration leaseDuration,
            final ListenerObserver observer) {
        this(concurrency, chunkSize, fixedRetryDelay, fixedRetryDelay, leaseDuration, observer);
    }

    public ListenerOptions(final int concurrency, final int chunkSize, final Duration fixedRetryDelay) {
        this(concurrency, chunkSize, fixedRetryDelay, Duration.ofSeconds(30), ListenerObserver.ignoring());
    }

    public static ListenerOptions defaults() {
        return new ListenerOptions(
                1,
                1,
                Duration.ofSeconds(1),
                Duration.ofMinutes(5),
                Duration.ofSeconds(30),
                ListenerObserver.ignoring());
    }

    Duration retryDelayAfter(final int deliveryCount) {
        final long factor;
        factor = 1L << Math.clamp(deliveryCount - 1L, 0, MAX_DOUBLINGS);
        return retryDelay.compareTo(maxRetryDelay.dividedBy(factor)) > 0
                ? maxRetryDelay
                : retryDelay.multipliedBy(factor);
    }
}
