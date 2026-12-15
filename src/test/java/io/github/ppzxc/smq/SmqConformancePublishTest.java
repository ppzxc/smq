package io.github.ppzxc.smq;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

abstract class SmqConformancePublishTest extends SmqConformanceFixture {

    private static long invalidBatchQueueCount(final Queue queue) {
        final List<OutgoingMessage> batch;
        batch = new ArrayList<>();
        batch.add(msg("a"));
        batch.add(null);
        batch.add(msg("c"));
        Assertions.assertThrows(
                NullPointerException.class, () -> queue.publish(batch), "Publishing a null batch element should fail.");
        return queue.counts().ready();
    }

    @Test
    @DisplayName("발행하면 id 목록을 돌려주고 단건 발행도 된다")
    void batchPublishingReturnsOneIdPerMessage() {
        final Queue q;
        final List<MessageId> ids;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        Assertions.assertEquals(3, ids.size(), "Size should match the expected value.");
    }

    @Test
    @DisplayName("배치 발행한 메시지의 id는 순서대로 반환된다")
    void batchPublishingReturnsIdsInOrder() {
        final Queue q;
        final List<MessageId> ids;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        Assertions.assertEquals(ids.stream().sorted().toList(), ids, "Ids should match the expected value.");
    }

    @Test
    @DisplayName("배치 발행한 메시지의 id는 중복되지 않는다")
    void batchPublishingReturnsDistinctIds() {
        final Queue q;
        final List<MessageId> ids;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        Assertions.assertEquals(3L, ids.stream().distinct().count(), "Count should match the expected value.");
    }

    @Test
    @DisplayName("단건 발행의 id는 이전 배치보다 크다")
    void singlePublishFollowsBatchIds() {
        final Queue q;
        final List<MessageId> ids;
        final MessageId single;
        q = this.open().declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        single = q.publish(msg("d"));
        Assertions.assertTrue(single.compareTo(ids.getLast()) > 0, "Compare to should be greater than 0.");
    }

    @Test
    @DisplayName("payload와 헤더가 그대로 전달된다 — published Payload Is Preserved")
    void publishedPayloadIsPreserved() throws InterruptedException {
        final Queue q;
        final byte[] payload;
        final Map<String, String> headers;
        final Message m;
        q = this.open().declare("q", QueueOptions.defaults());
        payload = new byte[] {0, 1, 2, -1, 0};
        headers = Map.of("k", "v", "한글", "값", "empty", "");
        q.publish(OutgoingMessage.of(payload).withHeaders(headers));
        m = q.pull(1, Duration.ZERO).messages().getFirst();
        Assertions.assertArrayEquals(payload, m.payload().toByteArray(), "Payload should match the expected value.");
    }

    @Test
    @DisplayName("payload와 헤더가 그대로 전달된다 — published Headers Are Preserved")
    void publishedHeadersArePreserved() throws InterruptedException {
        final Queue q;
        final byte[] payload;
        final Map<String, String> headers;
        final Message m;
        q = this.open().declare("q", QueueOptions.defaults());
        payload = new byte[] {0, 1, 2, -1, 0};
        headers = Map.of("k", "v", "한글", "값", "empty", "");
        q.publish(OutgoingMessage.of(payload).withHeaders(headers));
        m = q.pull(1, Duration.ZERO).messages().getFirst();
        Assertions.assertEquals(headers, m.headers(), "Headers should match the expected value.");
    }

    @Test
    @DisplayName("발행 뒤 외부 payload와 헤더를 바꿔도 메시지는 그대로다 — published Payload Is Defensively Copied")
    void publishedPayloadIsDefensivelyCopied() throws InterruptedException {
        final Queue q;
        final byte[] payload;
        final Map<String, String> headers;
        final OutgoingMessage outgoing;
        final Message message;
        q = this.open().declare("q", QueueOptions.defaults());
        payload = new byte[] {1, 2};
        headers = new HashMap<>(Map.of("key", "original"));
        outgoing = new OutgoingMessage(Payload.copyOf(payload), headers);
        q.publish(outgoing);
        payload[0] = 9;
        headers.put("key", "changed");
        outgoing.payload().toByteArray()[1] = 9;
        message = q.pull(1, Duration.ZERO).messages().getFirst();
        Assertions.assertArrayEquals(
                new byte[] {1, 2}, message.payload().toByteArray(), "Payload should match the expected value.");
    }

    @Test
    @DisplayName("발행 뒤 외부 payload와 헤더를 바꿔도 메시지는 그대로다 — published Headers Are Defensively Copied")
    void publishedHeadersAreDefensivelyCopied() throws InterruptedException {
        final Queue q;
        final byte[] payload;
        final Map<String, String> headers;
        final OutgoingMessage outgoing;
        final Message message;
        q = this.open().declare("q", QueueOptions.defaults());
        payload = new byte[] {1, 2};
        headers = new HashMap<>(Map.of("key", "original"));
        outgoing = new OutgoingMessage(Payload.copyOf(payload), headers);
        q.publish(outgoing);
        payload[0] = 9;
        headers.put("key", "changed");
        outgoing.payload().toByteArray()[1] = 9;
        message = q.pull(1, Duration.ZERO).messages().getFirst();
        Assertions.assertEquals(
                Map.of("key", "original"), message.headers(), "Headers should match the expected value.");
    }

    @Test
    @DisplayName("짝이 없는 surrogate를 헤더에 허용하지 않는다")
    void unpairedSurrogatesAreNotAllowedInTheHeader() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new OutgoingMessage(Payload.empty(), Map.of("?", "one", "\ud800", "two"), Duration.ZERO),
                "Construction should throw IllegalArgumentException.");
    }

    @Test
    @DisplayName("발행 배치는 원자적이다 중간에 잘못된 원소가 있으면 하나도 들어가지 않는다 — invalid Publish Batch Throws")
    void invalidPublishBatchThrows() {
        final Queue q;
        final List<OutgoingMessage> batch;
        q = this.open().declare("q", QueueOptions.defaults());
        batch = new ArrayList<>();
        batch.add(msg("a"));
        batch.add(null);
        batch.add(msg("c"));
        Assertions.assertThrows(
                NullPointerException.class, () -> q.publish(batch), "Publish should throw NullPointerException.");
    }

    @Test
    @DisplayName("발행 배치는 원자적이다 중간에 잘못된 원소가 있으면 하나도 들어가지 않는다 — invalid Publish Batch Changes No Messages")
    void invalidPublishBatchChangesNoMessages() {
        final Queue q;
        q = this.open().declare("q", QueueOptions.defaults());
        Assertions.assertEquals(0L, invalidBatchQueueCount(q), "An invalid batch should leave the queue unchanged.");
    }

    @Test
    @DisplayName("FIFO 순서는 발행 순서와 배치 경계를 넘어 유지된다")
    void fifoOrderFollowsPublishOrderAcrossBatches() throws InterruptedException {
        final Queue q;
        final List<String> got;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("1"), msg("2")));
        q.publish(msg("3"));
        q.publish(List.of(msg("4"), msg("5")));
        got = new ArrayList<>();
        for (final Message m : q.pull(2, Duration.ZERO).messages()) {
            got.add(text(m));
        }
        for (final Message m : q.pull(10, Duration.ZERO).messages()) {
            got.add(text(m));
        }
        Assertions.assertEquals(List.of("1", "2", "3", "4", "5"), got, "Got should match the expected value.");
    }
}
