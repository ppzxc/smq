package io.github.ppzxc.smq.testing;

public enum InvalidPull {
    ZERO_COUNT,
    NEGATIVE_COUNT,
    NEGATIVE_WAIT,
    ZERO_LEASE,
    NEGATIVE_LEASE
}
