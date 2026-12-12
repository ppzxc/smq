package io.github.ppzxc.smq.testing;

import io.github.ppzxc.smq.QueueCounts;

public record ConcurrentDeliveryResult(int total, int duplicates, int seenCount, QueueCounts counts) {}
