package io.github.ppzxc.smq.testing;

import io.github.ppzxc.smq.Chunk;
import io.github.ppzxc.smq.MessageId;
import io.github.ppzxc.smq.Queue;
import io.github.ppzxc.smq.Settlement;

public record CenturyScenario(Queue queue, MessageId id, Chunk chunk, Settlement.Builder settlement) {}
