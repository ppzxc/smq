package io.github.ppzxc.smq.storage;

import static io.github.ppzxc.smq.CallResults.evaluate;
import static io.github.ppzxc.smq.CallResults.evaluatePmdArgument;
import static java.util.Objects.requireNonNull;

import io.github.ppzxc.smq.Message;
import io.github.ppzxc.smq.MessageId;
import io.github.ppzxc.smq.Outcome;
import io.github.ppzxc.smq.OutgoingMessage;
import io.github.ppzxc.smq.Payload;
import io.github.ppzxc.smq.QueueCounts;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.Uncheck;
import io.github.ppzxc.smq.storage.Disposition.Kind;
import java.lang.Thread.State;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

abstract class StorageContractLeaseTest {

    static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

    static final Duration LEASE = Duration.ofSeconds(10L);

    @TempDir
    Path dir;

    Storage storage;

    abstract StorageFactory factory();

    private static OutgoingMessage message(final int b) {
        return new OutgoingMessage(Payload.copyOf(new byte[] {(byte) b}), Map.of());
    }

    @BeforeEach
    void openStorage() {
        this.storage = this.factory().open(this.dir);
    }

    @AfterEach
    void closeStorage() {
        this.storage.close();
    }

    @Test
    @DisplayName("OutgoingMessage를 만든 뒤 원본 배열과 맵을 바꿔도 발행 결과는 생성 시점 값이다")
    void publishUsesTheConstructionTimeSnapshot() {
        final byte[] payload;
        final Map<String, String> headers;
        final OutgoingMessage message;
        final Message pulled;
        payload = new byte[] {1, 2};
        headers = new HashMap<>();
        headers.put("key", "original");
        message = new OutgoingMessage(Payload.copyOf(payload), headers);
        payload[0] = 9;
        headers.put("key", "changed");
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message), InstantSource.fixed(T0));
        pulled = this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0))
                .messages()
                .getFirst();
        Assertions.assertEquals(
                List.of(ByteBuffer.wrap(new byte[] {1, 2}), Map.of("key", "original")),
                List.of(ByteBuffer.wrap(pulled.payload().toByteArray()), pulled.headers()),
                "Payload and headers should match the expected value.");
    }

    @Test
    @DisplayName("발행 뒤 원본 배열과 맵을 바꿔도 저장된 메시지는 바뀌지 않는다")
    void publishedMessageIsIsolatedFromCallerMutations() {
        final byte[] payload;
        final Map<String, String> headers;
        final OutgoingMessage message;
        final Message pulled;
        payload = new byte[] {1, 2};
        headers = new HashMap<>();
        headers.put("key", "original");
        message = new OutgoingMessage(Payload.copyOf(payload), headers);
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message), InstantSource.fixed(T0));
        payload[0] = 9;
        headers.put("key", "changed");
        pulled = this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0))
                .messages()
                .getFirst();
        Assertions.assertEquals(
                List.of(ByteBuffer.wrap(new byte[] {1, 2}), Map.of("key", "original")),
                List.of(ByteBuffer.wrap(pulled.payload().toByteArray()), pulled.headers()),
                "Payload and headers should match the expected value.");
    }

    @Test
    @DisplayName("단일 활성 리스가 꺼내기를 막으면 끝난 지연과 만료 리스 집계를 유지한다 — check 1")
    void ifASingleActiveLeasePreventsAFetchTheCompletedDelayAndExpiredLeaseCountsAreMaintainedCheck1() {
        final int assertionValue1Argument2;
        this.storage.declare("q", QueueOptions.defaults().singleActiveConsumer(true));
        this.storage.publish(
                "q",
                List.of(
                        message(1),
                        new OutgoingMessage(Payload.copyOf(new byte[] {2}), Map.of(), Duration.ofSeconds(5L)),
                        new OutgoingMessage(Payload.copyOf(new byte[] {3}), Map.of(), Duration.ofSeconds(20L))),
                InstantSource.fixed(T0));
        assertionValue1Argument2 = this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0))
                .messages()
                .size();
        Assertions.assertEquals(1, assertionValue1Argument2, "Size should match the expected value.");
        evaluate(new QueueCounts(0L, 1L, 2L));
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(5L)))
                .messages()
                .isEmpty());
        evaluate(new QueueCounts(0L, 1L, 2L));
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(10L)))
                .messages()
                .size());
        evaluate(new QueueCounts(1L, 1L, 1L));
    }

    @Test
    @DisplayName("단일 활성 리스가 꺼내기를 막으면 끝난 지연과 만료 리스 집계를 유지한다 — check 2")
    void ifASingleActiveLeasePreventsAFetchTheCompletedDelayAndExpiredLeaseCountsAreMaintainedCheck2() {
        final QueueCounts assertionValue2Argument1;
        final QueueCounts assertionValue2Argument2;
        this.storage.declare("q", QueueOptions.defaults().singleActiveConsumer(true));
        this.storage.publish(
                "q",
                List.of(
                        message(1),
                        new OutgoingMessage(Payload.copyOf(new byte[] {2}), Map.of(), Duration.ofSeconds(5L)),
                        new OutgoingMessage(Payload.copyOf(new byte[] {3}), Map.of(), Duration.ofSeconds(20L))),
                InstantSource.fixed(T0));
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0))
                .messages()
                .size());
        assertionValue2Argument1 = new QueueCounts(0L, 1L, 2L);
        assertionValue2Argument2 = this.storage.counts("q");
        Assertions.assertEquals(
                assertionValue2Argument1, assertionValue2Argument2, "Counts should match the expected value.");
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(5L)))
                .messages()
                .isEmpty());
        evaluate(new QueueCounts(0L, 1L, 2L));
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(10L)))
                .messages()
                .size());
        evaluate(new QueueCounts(1L, 1L, 1L));
    }

    @Test
    @DisplayName("단일 활성 리스가 꺼내기를 막으면 끝난 지연과 만료 리스 집계를 유지한다 — check 3")
    void ifASingleActiveLeasePreventsAFetchTheCompletedDelayAndExpiredLeaseCountsAreMaintainedCheck3() {
        final boolean assertionValue3Argument1;
        this.storage.declare("q", QueueOptions.defaults().singleActiveConsumer(true));
        this.storage.publish(
                "q",
                List.of(
                        message(1),
                        new OutgoingMessage(Payload.copyOf(new byte[] {2}), Map.of(), Duration.ofSeconds(5L)),
                        new OutgoingMessage(Payload.copyOf(new byte[] {3}), Map.of(), Duration.ofSeconds(20L))),
                InstantSource.fixed(T0));
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0))
                .messages()
                .size());
        evaluate(new QueueCounts(0L, 1L, 2L));
        assertionValue3Argument1 = this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(5L)))
                .messages()
                .isEmpty();
        Assertions.assertTrue(assertionValue3Argument1, "Messages should be empty.");
        evaluate(new QueueCounts(0L, 1L, 2L));
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(10L)))
                .messages()
                .size());
        evaluate(new QueueCounts(1L, 1L, 1L));
    }

    @Test
    @DisplayName("단일 활성 리스가 꺼내기를 막으면 끝난 지연과 만료 리스 집계를 유지한다 — check 4")
    void ifASingleActiveLeasePreventsAFetchTheCompletedDelayAndExpiredLeaseCountsAreMaintainedCheck4() {
        final QueueCounts assertionValue4Argument1;
        final QueueCounts assertionValue4Argument2;
        this.storage.declare("q", QueueOptions.defaults().singleActiveConsumer(true));
        this.storage.publish(
                "q",
                List.of(
                        message(1),
                        new OutgoingMessage(Payload.copyOf(new byte[] {2}), Map.of(), Duration.ofSeconds(5L)),
                        new OutgoingMessage(Payload.copyOf(new byte[] {3}), Map.of(), Duration.ofSeconds(20L))),
                InstantSource.fixed(T0));
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0))
                .messages()
                .size());
        evaluate(new QueueCounts(0L, 1L, 2L));
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(5L)))
                .messages()
                .isEmpty());
        assertionValue4Argument1 = new QueueCounts(0L, 1L, 2L);
        assertionValue4Argument2 = this.storage.counts("q");
        Assertions.assertEquals(
                assertionValue4Argument1, assertionValue4Argument2, "Counts should match the expected value.");
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(10L)))
                .messages()
                .size());
        evaluate(new QueueCounts(1L, 1L, 1L));
    }

    @Test
    @DisplayName("단일 활성 리스가 꺼내기를 막으면 끝난 지연과 만료 리스 집계를 유지한다 — check 5")
    void ifASingleActiveLeasePreventsAFetchTheCompletedDelayAndExpiredLeaseCountsAreMaintainedCheck5() {
        final int assertionValue5Argument2;
        this.storage.declare("q", QueueOptions.defaults().singleActiveConsumer(true));
        this.storage.publish(
                "q",
                List.of(
                        message(1),
                        new OutgoingMessage(Payload.copyOf(new byte[] {2}), Map.of(), Duration.ofSeconds(5L)),
                        new OutgoingMessage(Payload.copyOf(new byte[] {3}), Map.of(), Duration.ofSeconds(20L))),
                InstantSource.fixed(T0));
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0))
                .messages()
                .size());
        evaluate(new QueueCounts(0L, 1L, 2L));
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(5L)))
                .messages()
                .isEmpty());
        evaluate(new QueueCounts(0L, 1L, 2L));
        assertionValue5Argument2 = this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(10L)))
                .messages()
                .size();
        Assertions.assertEquals(1, assertionValue5Argument2, "Size should match the expected value.");
        evaluate(new QueueCounts(1L, 1L, 1L));
    }

    @Test
    @DisplayName("단일 활성 리스가 꺼내기를 막으면 끝난 지연과 만료 리스 집계를 유지한다 — check 6")
    void ifASingleActiveLeasePreventsAFetchTheCompletedDelayAndExpiredLeaseCountsAreMaintainedCheck6() {
        final QueueCounts assertionValue6Argument1;
        final QueueCounts assertionValue6Argument2;
        this.storage.declare("q", QueueOptions.defaults().singleActiveConsumer(true));
        this.storage.publish(
                "q",
                List.of(
                        message(1),
                        new OutgoingMessage(Payload.copyOf(new byte[] {2}), Map.of(), Duration.ofSeconds(5L)),
                        new OutgoingMessage(Payload.copyOf(new byte[] {3}), Map.of(), Duration.ofSeconds(20L))),
                InstantSource.fixed(T0));
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0))
                .messages()
                .size());
        evaluate(new QueueCounts(0L, 1L, 2L));
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(5L)))
                .messages()
                .isEmpty());
        evaluate(new QueueCounts(0L, 1L, 2L));
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(10L)))
                .messages()
                .size());
        assertionValue6Argument1 = new QueueCounts(1L, 1L, 1L);
        assertionValue6Argument2 = this.storage.counts("q");
        Assertions.assertEquals(
                assertionValue6Argument1, assertionValue6Argument2, "Counts should match the expected value.");
    }

    @Test
    @DisplayName("가상 시계 명령열은 독립 리스 모델과 만료 정각에도 일치한다 — check 1")
    void theVirtualClockCommandQueueAlsoMatchesTheIndependentLeaseModelAndTheExactExpirationTimeCheck1() {
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel model;
        final List<MessageId> published;
        final PullResult oldLease;
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel.ExpectedPull expectedOld;
        final List<MessageId> assertionValue1Argument1;
        final List<MessageId> assertionValue1Argument2;
        final Instant oldDeadline;
        final Instant atDeadline;
        final PullResult redelivery;
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel.ExpectedPull expectedRedelivery;
        this.storage.declare("q", QueueOptions.defaults());
        model = new io.github.ppzxc.smq.storage.testing.LeaseReferenceModel();
        published = this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        model.publish(published);
        oldLease = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        expectedOld = model.pull(T0, LEASE);
        assertionValue1Argument1 = expectedOld.messages();
        assertionValue1Argument2 = oldLease.messages().stream().map(Message::id).toList();
        Assertions.assertEquals(
                assertionValue1Argument1, assertionValue1Argument2, "Messages should match the expected value.");
        oldDeadline = T0.plus(LEASE);
        atDeadline = oldDeadline;
        redelivery = this.storage.pull("q", 1, LEASE, InstantSource.fixed(atDeadline));
        expectedRedelivery = model.pull(atDeadline, LEASE);
        evaluate(this.storage.settle(
                requireNonNull(oldLease.token()),
                List.of(new Disposition(oldLease.messages().getFirst().id(), Kind.ACK)),
                InstantSource.fixed(atDeadline)));
        evaluate(model.settle(oldLease.messages().getFirst().id(), expectedOld.generation()));
        evaluate(this.storage.settle(
                requireNonNull(redelivery.token()),
                List.of(new Disposition(redelivery.messages().getFirst().id(), Kind.ACK)),
                InstantSource.fixed(atDeadline)));
        evaluate(model.settle(redelivery.messages().getFirst().id(), expectedRedelivery.generation()));
        evaluate(this.storage.pull("q", 1, LEASE, InstantSource.fixed(atDeadline)));
        evaluate(model.pull(atDeadline, LEASE).messages());
    }

    @Test
    @DisplayName("가상 시계 명령열은 독립 리스 모델과 만료 정각에도 일치한다 — check 2")
    void theVirtualClockCommandQueueAlsoMatchesTheIndependentLeaseModelAndTheExactExpirationTimeCheck2() {
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel model;
        final List<MessageId> published;
        final PullResult oldLease;
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel.ExpectedPull expectedOld;
        final Instant oldDeadline;
        final QueueCounts assertionValue2Argument1;
        final QueueCounts assertionValue2Argument2;
        final Instant atDeadline;
        final PullResult redelivery;
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel.ExpectedPull expectedRedelivery;
        this.storage.declare("q", QueueOptions.defaults());
        model = new io.github.ppzxc.smq.storage.testing.LeaseReferenceModel();
        published = this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        model.publish(published);
        oldLease = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        expectedOld = model.pull(T0, LEASE);
        oldDeadline = T0.plus(LEASE);
        assertionValue2Argument1 = model.counts();
        assertionValue2Argument2 = this.storage.counts("q");
        Assertions.assertEquals(
                assertionValue2Argument1, assertionValue2Argument2, "Counts should match the expected value.");
        atDeadline = oldDeadline;
        redelivery = this.storage.pull("q", 1, LEASE, InstantSource.fixed(atDeadline));
        expectedRedelivery = model.pull(atDeadline, LEASE);
        evaluate(this.storage.settle(
                requireNonNull(oldLease.token()),
                List.of(new Disposition(oldLease.messages().getFirst().id(), Kind.ACK)),
                InstantSource.fixed(atDeadline)));
        evaluate(model.settle(oldLease.messages().getFirst().id(), expectedOld.generation()));
        evaluate(this.storage.settle(
                requireNonNull(redelivery.token()),
                List.of(new Disposition(redelivery.messages().getFirst().id(), Kind.ACK)),
                InstantSource.fixed(atDeadline)));
        evaluate(model.settle(redelivery.messages().getFirst().id(), expectedRedelivery.generation()));
        evaluate(this.storage.pull("q", 1, LEASE, InstantSource.fixed(atDeadline)));
        evaluate(model.pull(atDeadline, LEASE).messages());
    }

    @Test
    @DisplayName("가상 시계 명령열은 독립 리스 모델과 만료 정각에도 일치한다 — check 3")
    void theVirtualClockCommandQueueAlsoMatchesTheIndependentLeaseModelAndTheExactExpirationTimeCheck3() {
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel model;
        final List<MessageId> published;
        final PullResult oldLease;
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel.ExpectedPull expectedOld;
        final Instant oldDeadline;
        final Instant atDeadline;
        final PullResult redelivery;
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel.ExpectedPull expectedRedelivery;
        final List<MessageId> assertionValue3Argument1;
        final List<MessageId> assertionValue3Argument2;
        this.storage.declare("q", QueueOptions.defaults());
        model = new io.github.ppzxc.smq.storage.testing.LeaseReferenceModel();
        published = this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        model.publish(published);
        oldLease = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        expectedOld = model.pull(T0, LEASE);
        oldDeadline = T0.plus(LEASE);
        atDeadline = oldDeadline;
        redelivery = this.storage.pull("q", 1, LEASE, InstantSource.fixed(atDeadline));
        expectedRedelivery = model.pull(atDeadline, LEASE);
        assertionValue3Argument1 = expectedRedelivery.messages();
        assertionValue3Argument2 =
                redelivery.messages().stream().map(Message::id).toList();
        Assertions.assertEquals(
                assertionValue3Argument1, assertionValue3Argument2, "Messages should match the expected value.");
        evaluate(this.storage.settle(
                requireNonNull(oldLease.token()),
                List.of(new Disposition(oldLease.messages().getFirst().id(), Kind.ACK)),
                InstantSource.fixed(atDeadline)));
        evaluate(model.settle(oldLease.messages().getFirst().id(), expectedOld.generation()));
        evaluate(this.storage.settle(
                requireNonNull(redelivery.token()),
                List.of(new Disposition(redelivery.messages().getFirst().id(), Kind.ACK)),
                InstantSource.fixed(atDeadline)));
        evaluate(model.settle(redelivery.messages().getFirst().id(), expectedRedelivery.generation()));
        evaluate(this.storage.pull("q", 1, LEASE, InstantSource.fixed(atDeadline)));
        evaluate(model.pull(atDeadline, LEASE).messages());
    }

    @Test
    @DisplayName("가상 시계 명령열은 독립 리스 모델과 만료 정각에도 일치한다 — check 4")
    void theVirtualClockCommandQueueAlsoMatchesTheIndependentLeaseModelAndTheExactExpirationTimeCheck4() {
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel model;
        final List<MessageId> published;
        final PullResult oldLease;
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel.ExpectedPull expectedOld;
        final Instant oldDeadline;
        final Instant atDeadline;
        final PullResult redelivery;
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel.ExpectedPull expectedRedelivery;
        final QueueCounts assertionValue4Argument1;
        final QueueCounts assertionValue4Argument2;
        this.storage.declare("q", QueueOptions.defaults());
        model = new io.github.ppzxc.smq.storage.testing.LeaseReferenceModel();
        published = this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        model.publish(published);
        oldLease = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        expectedOld = model.pull(T0, LEASE);
        oldDeadline = T0.plus(LEASE);
        atDeadline = oldDeadline;
        redelivery = this.storage.pull("q", 1, LEASE, InstantSource.fixed(atDeadline));
        expectedRedelivery = model.pull(atDeadline, LEASE);
        assertionValue4Argument1 = model.counts();
        assertionValue4Argument2 = this.storage.counts("q");
        Assertions.assertEquals(
                assertionValue4Argument1, assertionValue4Argument2, "Counts should match the expected value.");
        evaluate(this.storage.settle(
                requireNonNull(oldLease.token()),
                List.of(new Disposition(oldLease.messages().getFirst().id(), Kind.ACK)),
                InstantSource.fixed(atDeadline)));
        evaluate(model.settle(oldLease.messages().getFirst().id(), expectedOld.generation()));
        evaluate(this.storage.settle(
                requireNonNull(redelivery.token()),
                List.of(new Disposition(redelivery.messages().getFirst().id(), Kind.ACK)),
                InstantSource.fixed(atDeadline)));
        evaluate(model.settle(redelivery.messages().getFirst().id(), expectedRedelivery.generation()));
        evaluate(this.storage.pull("q", 1, LEASE, InstantSource.fixed(atDeadline)));
        evaluate(model.pull(atDeadline, LEASE).messages());
    }

    @Test
    @DisplayName("가상 시계 명령열은 독립 리스 모델과 만료 정각에도 일치한다 — check 5")
    void theVirtualClockCommandQueueAlsoMatchesTheIndependentLeaseModelAndTheExactExpirationTimeCheck5() {
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel model;
        final List<MessageId> published;
        final PullResult oldLease;
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel.ExpectedPull expectedOld;
        final Instant oldDeadline;
        final Instant atDeadline;
        final PullResult redelivery;
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel.ExpectedPull expectedRedelivery;
        final Outcome assertionValue5Argument2;
        this.storage.declare("q", QueueOptions.defaults());
        model = new io.github.ppzxc.smq.storage.testing.LeaseReferenceModel();
        published = this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        model.publish(published);
        oldLease = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        expectedOld = model.pull(T0, LEASE);
        oldDeadline = T0.plus(LEASE);
        atDeadline = oldDeadline;
        redelivery = this.storage.pull("q", 1, LEASE, InstantSource.fixed(atDeadline));
        expectedRedelivery = model.pull(atDeadline, LEASE);
        evaluate(this.storage.settle(
                requireNonNull(oldLease.token()),
                List.of(new Disposition(oldLease.messages().getFirst().id(), Kind.ACK)),
                InstantSource.fixed(atDeadline)));
        assertionValue5Argument2 = model.settle(oldLease.messages().getFirst().id(), expectedOld.generation());
        Assertions.assertEquals(Outcome.STALE, assertionValue5Argument2, "Settlement should match the expected value.");
        evaluate(this.storage.settle(
                requireNonNull(redelivery.token()),
                List.of(new Disposition(redelivery.messages().getFirst().id(), Kind.ACK)),
                InstantSource.fixed(atDeadline)));
        evaluate(model.settle(redelivery.messages().getFirst().id(), expectedRedelivery.generation()));
        evaluate(this.storage.pull("q", 1, LEASE, InstantSource.fixed(atDeadline)));
        evaluate(model.pull(atDeadline, LEASE).messages());
    }

    @Test
    @DisplayName("가상 시계 명령열은 독립 리스 모델과 만료 정각에도 일치한다 — check 6")
    void theVirtualClockCommandQueueAlsoMatchesTheIndependentLeaseModelAndTheExactExpirationTimeCheck6() {
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel model;
        final List<MessageId> published;
        final PullResult oldLease;
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel.ExpectedPull expectedOld;
        final Instant oldDeadline;
        final Instant atDeadline;
        final PullResult redelivery;
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel.ExpectedPull expectedRedelivery;
        final List<Result> stale;
        final Outcome assertionValue6Argument2;
        this.storage.declare("q", QueueOptions.defaults());
        model = new io.github.ppzxc.smq.storage.testing.LeaseReferenceModel();
        published = this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        model.publish(published);
        oldLease = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        expectedOld = model.pull(T0, LEASE);
        oldDeadline = T0.plus(LEASE);
        atDeadline = oldDeadline;
        redelivery = this.storage.pull("q", 1, LEASE, InstantSource.fixed(atDeadline));
        expectedRedelivery = model.pull(atDeadline, LEASE);
        stale = this.storage.settle(
                requireNonNull(oldLease.token()),
                List.of(new Disposition(oldLease.messages().getFirst().id(), Kind.ACK)),
                InstantSource.fixed(atDeadline));
        evaluate(model.settle(oldLease.messages().getFirst().id(), expectedOld.generation()));
        assertionValue6Argument2 = stale.getFirst().outcome();
        Assertions.assertEquals(Outcome.STALE, assertionValue6Argument2, "Outcome should match the expected value.");
        evaluate(this.storage.settle(
                requireNonNull(redelivery.token()),
                List.of(new Disposition(redelivery.messages().getFirst().id(), Kind.ACK)),
                InstantSource.fixed(atDeadline)));
        evaluate(model.settle(redelivery.messages().getFirst().id(), expectedRedelivery.generation()));
        evaluate(this.storage.pull("q", 1, LEASE, InstantSource.fixed(atDeadline)));
        evaluate(model.pull(atDeadline, LEASE).messages());
    }

    @Test
    @DisplayName("가상 시계 명령열은 독립 리스 모델과 만료 정각에도 일치한다 — check 7")
    void theVirtualClockCommandQueueAlsoMatchesTheIndependentLeaseModelAndTheExactExpirationTimeCheck7() {
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel model;
        final List<MessageId> published;
        final PullResult oldLease;
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel.ExpectedPull expectedOld;
        final Instant oldDeadline;
        final Instant atDeadline;
        final PullResult redelivery;
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel.ExpectedPull expectedRedelivery;
        final Outcome assertionValue7Argument2;
        this.storage.declare("q", QueueOptions.defaults());
        model = new io.github.ppzxc.smq.storage.testing.LeaseReferenceModel();
        published = this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        model.publish(published);
        oldLease = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        expectedOld = model.pull(T0, LEASE);
        oldDeadline = T0.plus(LEASE);
        atDeadline = oldDeadline;
        redelivery = this.storage.pull("q", 1, LEASE, InstantSource.fixed(atDeadline));
        expectedRedelivery = model.pull(atDeadline, LEASE);
        evaluate(this.storage.settle(
                requireNonNull(oldLease.token()),
                List.of(new Disposition(oldLease.messages().getFirst().id(), Kind.ACK)),
                InstantSource.fixed(atDeadline)));
        evaluate(model.settle(oldLease.messages().getFirst().id(), expectedOld.generation()));
        evaluate(this.storage.settle(
                requireNonNull(redelivery.token()),
                List.of(new Disposition(redelivery.messages().getFirst().id(), Kind.ACK)),
                InstantSource.fixed(atDeadline)));
        assertionValue7Argument2 = model.settle(redelivery.messages().getFirst().id(), expectedRedelivery.generation());
        Assertions.assertEquals(Outcome.OK, assertionValue7Argument2, "Settlement should match the expected value.");
        evaluate(this.storage.pull("q", 1, LEASE, InstantSource.fixed(atDeadline)));
        evaluate(model.pull(atDeadline, LEASE).messages());
    }

    @Test
    @DisplayName("가상 시계 명령열은 독립 리스 모델과 만료 정각에도 일치한다 — check 8")
    void theVirtualClockCommandQueueAlsoMatchesTheIndependentLeaseModelAndTheExactExpirationTimeCheck8() {
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel model;
        final List<MessageId> published;
        final PullResult oldLease;
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel.ExpectedPull expectedOld;
        final Instant oldDeadline;
        final Instant atDeadline;
        final PullResult redelivery;
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel.ExpectedPull expectedRedelivery;
        final List<Result> current;
        final Outcome assertionValue8Argument2;
        this.storage.declare("q", QueueOptions.defaults());
        model = new io.github.ppzxc.smq.storage.testing.LeaseReferenceModel();
        published = this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        model.publish(published);
        oldLease = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        expectedOld = model.pull(T0, LEASE);
        oldDeadline = T0.plus(LEASE);
        atDeadline = oldDeadline;
        redelivery = this.storage.pull("q", 1, LEASE, InstantSource.fixed(atDeadline));
        expectedRedelivery = model.pull(atDeadline, LEASE);
        evaluate(this.storage.settle(
                requireNonNull(oldLease.token()),
                List.of(new Disposition(oldLease.messages().getFirst().id(), Kind.ACK)),
                InstantSource.fixed(atDeadline)));
        evaluate(model.settle(oldLease.messages().getFirst().id(), expectedOld.generation()));
        current = this.storage.settle(
                requireNonNull(redelivery.token()),
                List.of(new Disposition(redelivery.messages().getFirst().id(), Kind.ACK)),
                InstantSource.fixed(atDeadline));
        evaluate(model.settle(redelivery.messages().getFirst().id(), expectedRedelivery.generation()));
        assertionValue8Argument2 = current.getFirst().outcome();
        Assertions.assertEquals(Outcome.OK, assertionValue8Argument2, "Outcome should match the expected value.");
        evaluate(this.storage.pull("q", 1, LEASE, InstantSource.fixed(atDeadline)));
        evaluate(model.pull(atDeadline, LEASE).messages());
    }

    @Test
    @DisplayName("가상 시계 명령열은 독립 리스 모델과 만료 정각에도 일치한다 — check 9")
    void theVirtualClockCommandQueueAlsoMatchesTheIndependentLeaseModelAndTheExactExpirationTimeCheck9() {
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel model;
        final List<MessageId> published;
        final PullResult oldLease;
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel.ExpectedPull expectedOld;
        final Instant oldDeadline;
        final Instant atDeadline;
        final PullResult redelivery;
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel.ExpectedPull expectedRedelivery;
        final QueueCounts assertionValue9Argument1;
        final QueueCounts assertionValue9Argument2;
        this.storage.declare("q", QueueOptions.defaults());
        model = new io.github.ppzxc.smq.storage.testing.LeaseReferenceModel();
        published = this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        model.publish(published);
        oldLease = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        expectedOld = model.pull(T0, LEASE);
        oldDeadline = T0.plus(LEASE);
        atDeadline = oldDeadline;
        redelivery = this.storage.pull("q", 1, LEASE, InstantSource.fixed(atDeadline));
        expectedRedelivery = model.pull(atDeadline, LEASE);
        evaluate(this.storage.settle(
                requireNonNull(oldLease.token()),
                List.of(new Disposition(oldLease.messages().getFirst().id(), Kind.ACK)),
                InstantSource.fixed(atDeadline)));
        evaluate(model.settle(oldLease.messages().getFirst().id(), expectedOld.generation()));
        evaluate(this.storage.settle(
                requireNonNull(redelivery.token()),
                List.of(new Disposition(redelivery.messages().getFirst().id(), Kind.ACK)),
                InstantSource.fixed(atDeadline)));
        evaluate(model.settle(redelivery.messages().getFirst().id(), expectedRedelivery.generation()));
        assertionValue9Argument1 = model.counts();
        assertionValue9Argument2 = this.storage.counts("q");
        Assertions.assertEquals(
                assertionValue9Argument1, assertionValue9Argument2, "Counts should match the expected value.");
        evaluate(this.storage.pull("q", 1, LEASE, InstantSource.fixed(atDeadline)));
        evaluate(model.pull(atDeadline, LEASE).messages());
    }

    @Test
    @DisplayName("가상 시계 명령열은 독립 리스 모델과 만료 정각에도 일치한다 — check 10")
    void theVirtualClockCommandQueueAlsoMatchesTheIndependentLeaseModelAndTheExactExpirationTimeCheck10() {
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel model;
        final List<MessageId> published;
        final PullResult oldLease;
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel.ExpectedPull expectedOld;
        final Instant oldDeadline;
        final Instant atDeadline;
        final PullResult redelivery;
        final io.github.ppzxc.smq.storage.testing.LeaseReferenceModel.ExpectedPull expectedRedelivery;
        final PullResult finalPull;
        final List<MessageId> assertionValue10Argument1;
        final List<MessageId> assertionValue10Argument2;
        this.storage.declare("q", QueueOptions.defaults());
        model = new io.github.ppzxc.smq.storage.testing.LeaseReferenceModel();
        published = this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        model.publish(published);
        oldLease = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        expectedOld = model.pull(T0, LEASE);
        oldDeadline = T0.plus(LEASE);
        atDeadline = oldDeadline;
        redelivery = this.storage.pull("q", 1, LEASE, InstantSource.fixed(atDeadline));
        expectedRedelivery = model.pull(atDeadline, LEASE);
        evaluate(this.storage.settle(
                requireNonNull(oldLease.token()),
                List.of(new Disposition(oldLease.messages().getFirst().id(), Kind.ACK)),
                InstantSource.fixed(atDeadline)));
        evaluate(model.settle(oldLease.messages().getFirst().id(), expectedOld.generation()));
        evaluate(this.storage.settle(
                requireNonNull(redelivery.token()),
                List.of(new Disposition(redelivery.messages().getFirst().id(), Kind.ACK)),
                InstantSource.fixed(atDeadline)));
        evaluate(model.settle(redelivery.messages().getFirst().id(), expectedRedelivery.generation()));
        finalPull = this.storage.pull("q", 1, LEASE, InstantSource.fixed(atDeadline));
        assertionValue10Argument1 = model.pull(atDeadline, LEASE).messages();
        assertionValue10Argument2 =
                finalPull.messages().stream().map(Message::id).toList();
        Assertions.assertEquals(
                assertionValue10Argument1, assertionValue10Argument2, "Messages should match the expected value.");
    }

    @Test
    @DisplayName("리스 만료 정각의 재꺼내기와 정산 경합은 직렬 순서 중 하나와 일치한다 — check 1")
    void theReFetchAndSettlementRaceAtTheExactTimeOfLeaseExpirationCorrespondToOneOfTheSerialOrders()
            throws ExecutionException, InterruptedException, TimeoutException {
        final PullResult old;
        final CountDownLatch start;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        old = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        start = new CountDownLatch(1);
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            final Future<List<Result>> settle;
            final Future<PullResult> pull;
            final Result settled;
            final PullResult repulled;
            settle = executor.submit(() -> {
                start.await();
                return this.storage.settle(
                        requireNonNull(old.token()),
                        List.of(new Disposition(old.messages().getFirst().id(), Kind.ACK)),
                        InstantSource.fixed(T0.plus(LEASE)));
            });
            pull = executor.submit(() -> {
                start.await();
                return this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)));
            });
            start.countDown();
            settled = settle.get(5L, TimeUnit.SECONDS).getFirst();
            repulled = pull.get(5L, TimeUnit.SECONDS);
            if (settled.outcome() == Outcome.OK) {
                final var assertionValue5Argument1 = repulled.messages().isEmpty();
                Assertions.assertTrue(assertionValue5Argument1, "정산이 먼저 커밋되면 다시 꺼낼 메시지가 없다");
                final var assertionValue4Argument1 = new QueueCounts(0L, 0L, 0L);
                evaluatePmdArgument(assertionValue4Argument1);
                final var assertionValue4Argument2 = this.storage.counts("q");
                evaluatePmdArgument(assertionValue4Argument2);
            } else {
                final var assertionValue3Argument2 = settled.outcome();
                evaluatePmdArgument(assertionValue3Argument2);
                final var assertionValue2Argument1 = old.messages().getFirst().id();
                evaluatePmdArgument(assertionValue2Argument1);
                final var assertionValue2Argument2 =
                        repulled.messages().getFirst().id();
                evaluatePmdArgument(assertionValue2Argument2);
                final var assertionValue1Argument1 = new QueueCounts(0L, 1L, 0L);
                evaluatePmdArgument(assertionValue1Argument1);
                final var assertionValue1Argument2 = this.storage.counts("q");
                evaluatePmdArgument(assertionValue1Argument2);
            }
        }
    }

    @Test
    @DisplayName("리스 만료 정각의 재꺼내기와 정산 경합은 직렬 순서 중 하나와 일치한다 — check 2")
    void theReFetchAndSettlementRaceAtTheExactTimeOfLeaseExpirationCorrespondToOneOfTheSerialOrdersCheck2()
            throws ExecutionException, InterruptedException, TimeoutException {
        final PullResult old;
        final CountDownLatch start;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        old = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        start = new CountDownLatch(1);
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            final Future<List<Result>> settle;
            final Future<PullResult> pull;
            final Result settled;
            final PullResult repulled;
            settle = executor.submit(() -> {
                start.await();
                return this.storage.settle(
                        requireNonNull(old.token()),
                        List.of(new Disposition(old.messages().getFirst().id(), Kind.ACK)),
                        InstantSource.fixed(T0.plus(LEASE)));
            });
            pull = executor.submit(() -> {
                start.await();
                return this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)));
            });
            start.countDown();
            settled = settle.get(5L, TimeUnit.SECONDS).getFirst();
            repulled = pull.get(5L, TimeUnit.SECONDS);
            if (settled.outcome() == Outcome.OK) {
                final var assertionValue5Argument1 = repulled.messages().isEmpty();
                evaluatePmdArgument(assertionValue5Argument1);
                final var assertionValue4Argument1 = new QueueCounts(0L, 0L, 0L);
                final var assertionValue4Argument2 = this.storage.counts("q");
                Assertions.assertEquals(
                        assertionValue4Argument1, assertionValue4Argument2, "Counts should match the expected value.");
            } else {
                final var assertionValue3Argument2 = settled.outcome();
                evaluatePmdArgument(assertionValue3Argument2);
                final var assertionValue2Argument1 = old.messages().getFirst().id();
                evaluatePmdArgument(assertionValue2Argument1);
                final var assertionValue2Argument2 =
                        repulled.messages().getFirst().id();
                evaluatePmdArgument(assertionValue2Argument2);
                final var assertionValue1Argument1 = new QueueCounts(0L, 1L, 0L);
                evaluatePmdArgument(assertionValue1Argument1);
                final var assertionValue1Argument2 = this.storage.counts("q");
                evaluatePmdArgument(assertionValue1Argument2);
            }
        }
    }

    @Test
    @DisplayName("리스 만료 정각의 재꺼내기와 정산 경합은 직렬 순서 중 하나와 일치한다 — check 3")
    void theReFetchAndSettlementRaceAtTheExactTimeOfLeaseExpirationCorrespondToOneOfTheSerialOrdersCheck3()
            throws ExecutionException, InterruptedException, TimeoutException {
        final PullResult old;
        final CountDownLatch start;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        old = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        start = new CountDownLatch(1);
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            final Future<List<Result>> settle;
            final Future<PullResult> pull;
            final Result settled;
            final PullResult repulled;
            settle = executor.submit(() -> {
                start.await();
                return this.storage.settle(
                        requireNonNull(old.token()),
                        List.of(new Disposition(old.messages().getFirst().id(), Kind.ACK)),
                        InstantSource.fixed(T0.plus(LEASE)));
            });
            pull = executor.submit(() -> {
                start.await();
                return this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)));
            });
            start.countDown();
            settled = settle.get(5L, TimeUnit.SECONDS).getFirst();
            repulled = pull.get(5L, TimeUnit.SECONDS);
            if (settled.outcome() == Outcome.OK) {
                final var assertionValue5Argument1 = repulled.messages().isEmpty();
                evaluatePmdArgument(assertionValue5Argument1);
                final var assertionValue4Argument1 = new QueueCounts(0L, 0L, 0L);
                evaluatePmdArgument(assertionValue4Argument1);
                final var assertionValue4Argument2 = this.storage.counts("q");
                evaluatePmdArgument(assertionValue4Argument2);
            } else {
                final var assertionValue3Argument2 = settled.outcome();
                Assertions.assertEquals(
                        Outcome.STALE, assertionValue3Argument2, "Outcome should match the expected value.");
                final var assertionValue2Argument1 = old.messages().getFirst().id();
                evaluatePmdArgument(assertionValue2Argument1);
                final var assertionValue2Argument2 =
                        repulled.messages().getFirst().id();
                evaluatePmdArgument(assertionValue2Argument2);
                final var assertionValue1Argument1 = new QueueCounts(0L, 1L, 0L);
                evaluatePmdArgument(assertionValue1Argument1);
                final var assertionValue1Argument2 = this.storage.counts("q");
                evaluatePmdArgument(assertionValue1Argument2);
            }
        }
    }

    @Test
    @DisplayName("리스 만료 정각의 재꺼내기와 정산 경합은 직렬 순서 중 하나와 일치한다 — check 4")
    void theReFetchAndSettlementRaceAtTheExactTimeOfLeaseExpirationCorrespondToOneOfTheSerialOrdersCheck4()
            throws ExecutionException, InterruptedException, TimeoutException {
        final PullResult old;
        final CountDownLatch start;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        old = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        start = new CountDownLatch(1);
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            final Future<List<Result>> settle;
            final Future<PullResult> pull;
            final Result settled;
            final PullResult repulled;
            settle = executor.submit(() -> {
                start.await();
                return this.storage.settle(
                        requireNonNull(old.token()),
                        List.of(new Disposition(old.messages().getFirst().id(), Kind.ACK)),
                        InstantSource.fixed(T0.plus(LEASE)));
            });
            pull = executor.submit(() -> {
                start.await();
                return this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)));
            });
            start.countDown();
            settled = settle.get(5L, TimeUnit.SECONDS).getFirst();
            repulled = pull.get(5L, TimeUnit.SECONDS);
            if (settled.outcome() == Outcome.OK) {
                final var assertionValue5Argument1 = repulled.messages().isEmpty();
                evaluatePmdArgument(assertionValue5Argument1);
                final var assertionValue4Argument1 = new QueueCounts(0L, 0L, 0L);
                evaluatePmdArgument(assertionValue4Argument1);
                final var assertionValue4Argument2 = this.storage.counts("q");
                evaluatePmdArgument(assertionValue4Argument2);
            } else {
                final var assertionValue3Argument2 = settled.outcome();
                evaluatePmdArgument(assertionValue3Argument2);
                final var assertionValue2Argument1 = old.messages().getFirst().id();
                final var assertionValue2Argument2 =
                        repulled.messages().getFirst().id();
                Assertions.assertEquals(
                        assertionValue2Argument1,
                        assertionValue2Argument2,
                        "Message ID should match the expected value.");
                final var assertionValue1Argument1 = new QueueCounts(0L, 1L, 0L);
                evaluatePmdArgument(assertionValue1Argument1);
                final var assertionValue1Argument2 = this.storage.counts("q");
                evaluatePmdArgument(assertionValue1Argument2);
            }
        }
    }

    @Test
    @DisplayName("리스 만료 정각의 재꺼내기와 정산 경합은 직렬 순서 중 하나와 일치한다 — check 5")
    void theReFetchAndSettlementRaceAtTheExactTimeOfLeaseExpirationCorrespondToOneOfTheSerialOrdersCheck5()
            throws ExecutionException, InterruptedException, TimeoutException {
        final PullResult old;
        final CountDownLatch start;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        old = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        start = new CountDownLatch(1);
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            final Future<List<Result>> settle;
            final Future<PullResult> pull;
            final Result settled;
            final PullResult repulled;
            settle = executor.submit(() -> {
                start.await();
                return this.storage.settle(
                        requireNonNull(old.token()),
                        List.of(new Disposition(old.messages().getFirst().id(), Kind.ACK)),
                        InstantSource.fixed(T0.plus(LEASE)));
            });
            pull = executor.submit(() -> {
                start.await();
                return this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)));
            });
            start.countDown();
            settled = settle.get(5L, TimeUnit.SECONDS).getFirst();
            repulled = pull.get(5L, TimeUnit.SECONDS);
            if (settled.outcome() == Outcome.OK) {
                final var assertionValue5Argument1 = repulled.messages().isEmpty();
                evaluatePmdArgument(assertionValue5Argument1);
                final var assertionValue4Argument1 = new QueueCounts(0L, 0L, 0L);
                evaluatePmdArgument(assertionValue4Argument1);
                final var assertionValue4Argument2 = this.storage.counts("q");
                evaluatePmdArgument(assertionValue4Argument2);
            } else {
                final var assertionValue3Argument2 = settled.outcome();
                evaluatePmdArgument(assertionValue3Argument2);
                final var assertionValue2Argument1 = old.messages().getFirst().id();
                evaluatePmdArgument(assertionValue2Argument1);
                final var assertionValue2Argument2 =
                        repulled.messages().getFirst().id();
                evaluatePmdArgument(assertionValue2Argument2);
                final var assertionValue1Argument1 = new QueueCounts(0L, 1L, 0L);
                final var assertionValue1Argument2 = this.storage.counts("q");
                Assertions.assertEquals(
                        assertionValue1Argument1, assertionValue1Argument2, "Counts should match the expected value.");
            }
        }
    }

    @Test
    @DisplayName("lock을 기다리는 꺼내기를 interrupt하면 리스하지 않는다 — check 1")
    void ifAFetchOperationWaitingForALockIsInterruptedItWillNotBeLeased()
            throws ExecutionException, InterruptedException, TimeoutException {
        final CountDownLatch locked;
        final CountDownLatch release;
        final AtomicReference<Throwable> failure;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        locked = new CountDownLatch(1);
        release = new CountDownLatch(1);
        failure = new AtomicReference<>();
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            final Future<?> holder;
            final Thread pull;
            holder = executor.submit(() -> this.storage.publish("q", List.of(), () -> {
                locked.countDown();
                Uncheck.await(release);
                return T0;
            }));
            final var assertionValue5Argument1 = locked.await(5L, TimeUnit.SECONDS);
            Assertions.assertTrue(assertionValue5Argument1, "The operation should complete before the timeout.");
            pull = new Thread(() -> {
                try {
                    this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0), Duration.ofSeconds(30L));
                } catch (InterruptedException e) {
                    failure.set(e);
                }
            });
            pull.setUncaughtExceptionHandler((thread, error) -> failure.set(error));
            try {
                final long deadline;
                pull.start();
                deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                while (pull.getState() != State.TIMED_WAITING && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }
                final var assertionValue4Argument2 = pull.getState();
                evaluatePmdArgument(assertionValue4Argument2);
                pull.interrupt();
                pull.join(5000L);
                final var assertionValue3Argument1 = pull.isAlive();
                evaluatePmdArgument(assertionValue3Argument1);
                final var assertionValue2Argument2 = failure.get();
                evaluatePmdArgument(assertionValue2Argument2);
            } finally {
                pull.interrupt();
                release.countDown();
            }
            holder.get(5L, TimeUnit.SECONDS);
            final var assertionValue1Argument1 = new QueueCounts(1L, 0L, 0L);
            evaluatePmdArgument(assertionValue1Argument1);
            final var assertionValue1Argument2 = this.storage.counts("q");
            evaluatePmdArgument(assertionValue1Argument2);
        }
    }

    @Test
    @DisplayName("lock을 기다리는 꺼내기를 interrupt하면 리스하지 않는다 — check 2")
    void ifAFetchOperationWaitingForALockIsInterruptedItWillNotBeLeasedCheck2()
            throws ExecutionException, InterruptedException, TimeoutException {
        final CountDownLatch locked;
        final CountDownLatch release;
        final AtomicReference<Throwable> failure;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        locked = new CountDownLatch(1);
        release = new CountDownLatch(1);
        failure = new AtomicReference<>();
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            final Future<?> holder;
            final Thread pull;
            holder = executor.submit(() -> this.storage.publish("q", List.of(), () -> {
                locked.countDown();
                Uncheck.await(release);
                return T0;
            }));
            final var assertionValue5Argument1 = locked.await(5L, TimeUnit.SECONDS);
            evaluatePmdArgument(assertionValue5Argument1);
            pull = new Thread(() -> {
                try {
                    this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0), Duration.ofSeconds(30L));
                } catch (InterruptedException e) {
                    failure.set(e);
                }
            });
            pull.setUncaughtExceptionHandler((thread, error) -> failure.set(error));
            try {
                final long deadline;
                pull.start();
                deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                while (pull.getState() != State.TIMED_WAITING && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }
                final var assertionValue4Argument2 = pull.getState();
                Assertions.assertEquals(
                        State.TIMED_WAITING, assertionValue4Argument2, "State should match the expected value.");
                pull.interrupt();
                pull.join(5000L);
                final var assertionValue3Argument1 = pull.isAlive();
                evaluatePmdArgument(assertionValue3Argument1);
                final var assertionValue2Argument2 = failure.get();
                evaluatePmdArgument(assertionValue2Argument2);
            } finally {
                pull.interrupt();
                release.countDown();
            }
            holder.get(5L, TimeUnit.SECONDS);
            final var assertionValue1Argument1 = new QueueCounts(1L, 0L, 0L);
            evaluatePmdArgument(assertionValue1Argument1);
            final var assertionValue1Argument2 = this.storage.counts("q");
            evaluatePmdArgument(assertionValue1Argument2);
        }
    }

    @Test
    @DisplayName("lock을 기다리는 꺼내기를 interrupt하면 리스하지 않는다 — check 3")
    void ifAFetchOperationWaitingForALockIsInterruptedItWillNotBeLeasedCheck3()
            throws ExecutionException, InterruptedException, TimeoutException {
        final CountDownLatch locked;
        final CountDownLatch release;
        final AtomicReference<Throwable> failure;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        locked = new CountDownLatch(1);
        release = new CountDownLatch(1);
        failure = new AtomicReference<>();
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            final Future<?> holder;
            final Thread pull;
            holder = executor.submit(() -> this.storage.publish("q", List.of(), () -> {
                locked.countDown();
                Uncheck.await(release);
                return T0;
            }));
            final var assertionValue5Argument1 = locked.await(5L, TimeUnit.SECONDS);
            evaluatePmdArgument(assertionValue5Argument1);
            pull = new Thread(() -> {
                try {
                    this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0), Duration.ofSeconds(30L));
                } catch (InterruptedException e) {
                    failure.set(e);
                }
            });
            pull.setUncaughtExceptionHandler((thread, error) -> failure.set(error));
            try {
                final long deadline;
                pull.start();
                deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                while (pull.getState() != State.TIMED_WAITING && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }
                final var assertionValue4Argument2 = pull.getState();
                evaluatePmdArgument(assertionValue4Argument2);
                pull.interrupt();
                pull.join(5000L);
                final var assertionValue3Argument1 = pull.isAlive();
                Assertions.assertFalse(assertionValue3Argument1, "Pull should not be alive.");
                final var assertionValue2Argument2 = failure.get();
                evaluatePmdArgument(assertionValue2Argument2);
            } finally {
                pull.interrupt();
                release.countDown();
            }
            holder.get(5L, TimeUnit.SECONDS);
            final var assertionValue1Argument1 = new QueueCounts(1L, 0L, 0L);
            evaluatePmdArgument(assertionValue1Argument1);
            final var assertionValue1Argument2 = this.storage.counts("q");
            evaluatePmdArgument(assertionValue1Argument2);
        }
    }

    @Test
    @DisplayName("lock을 기다리는 꺼내기를 interrupt하면 리스하지 않는다 — check 4")
    void ifAFetchOperationWaitingForALockIsInterruptedItWillNotBeLeasedCheck4()
            throws ExecutionException, InterruptedException, TimeoutException {
        final CountDownLatch locked;
        final CountDownLatch release;
        final AtomicReference<Throwable> failure;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        locked = new CountDownLatch(1);
        release = new CountDownLatch(1);
        failure = new AtomicReference<>();
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            final Future<?> holder;
            final Thread pull;
            holder = executor.submit(() -> this.storage.publish("q", List.of(), () -> {
                locked.countDown();
                Uncheck.await(release);
                return T0;
            }));
            final var assertionValue5Argument1 = locked.await(5L, TimeUnit.SECONDS);
            evaluatePmdArgument(assertionValue5Argument1);
            pull = new Thread(() -> {
                try {
                    this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0), Duration.ofSeconds(30L));
                } catch (InterruptedException e) {
                    failure.set(e);
                }
            });
            pull.setUncaughtExceptionHandler((thread, error) -> failure.set(error));
            try {
                final long deadline;
                pull.start();
                deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                while (pull.getState() != State.TIMED_WAITING && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }
                final var assertionValue4Argument2 = pull.getState();
                evaluatePmdArgument(assertionValue4Argument2);
                pull.interrupt();
                pull.join(5000L);
                final var assertionValue3Argument1 = pull.isAlive();
                evaluatePmdArgument(assertionValue3Argument1);
                final var assertionValue2Argument2 = failure.get();
                Assertions.assertInstanceOf(
                        InterruptedException.class,
                        assertionValue2Argument2,
                        "Value should be an instance of InterruptedException.");
            } finally {
                pull.interrupt();
                release.countDown();
            }
            holder.get(5L, TimeUnit.SECONDS);
            final var assertionValue1Argument1 = new QueueCounts(1L, 0L, 0L);
            evaluatePmdArgument(assertionValue1Argument1);
            final var assertionValue1Argument2 = this.storage.counts("q");
            evaluatePmdArgument(assertionValue1Argument2);
        }
    }

    @Test
    @DisplayName("lock을 기다리는 꺼내기를 interrupt하면 리스하지 않는다 — check 5")
    void ifAFetchOperationWaitingForALockIsInterruptedItWillNotBeLeasedCheck5()
            throws ExecutionException, InterruptedException, TimeoutException {
        final CountDownLatch locked;
        final CountDownLatch release;
        final AtomicReference<Throwable> failure;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        locked = new CountDownLatch(1);
        release = new CountDownLatch(1);
        failure = new AtomicReference<>();
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            final Future<?> holder;
            final Thread pull;
            holder = executor.submit(() -> this.storage.publish("q", List.of(), () -> {
                locked.countDown();
                Uncheck.await(release);
                return T0;
            }));
            final var assertionValue5Argument1 = locked.await(5L, TimeUnit.SECONDS);
            evaluatePmdArgument(assertionValue5Argument1);
            pull = new Thread(() -> {
                try {
                    this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0), Duration.ofSeconds(30L));
                } catch (InterruptedException e) {
                    failure.set(e);
                }
            });
            pull.setUncaughtExceptionHandler((thread, error) -> failure.set(error));
            try {
                final long deadline;
                pull.start();
                deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                while (pull.getState() != State.TIMED_WAITING && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }
                final var assertionValue4Argument2 = pull.getState();
                evaluatePmdArgument(assertionValue4Argument2);
                pull.interrupt();
                pull.join(5000L);
                final var assertionValue3Argument1 = pull.isAlive();
                evaluatePmdArgument(assertionValue3Argument1);
                final var assertionValue2Argument2 = failure.get();
                evaluatePmdArgument(assertionValue2Argument2);
            } finally {
                pull.interrupt();
                release.countDown();
            }
            holder.get(5L, TimeUnit.SECONDS);
            final var assertionValue1Argument1 = new QueueCounts(1L, 0L, 0L);
            final var assertionValue1Argument2 = this.storage.counts("q");
            Assertions.assertEquals(
                    assertionValue1Argument1, assertionValue1Argument2, "Counts should match the expected value.");
        }
    }

    @Test
    @DisplayName("꺼낼 때마다 새 리스 토큰이 나온다 — first Pull Has Lease Token")
    void firstPullHasLeaseToken() {
        final LeaseToken first;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        first = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0)).token();
        this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        Assertions.assertNotNull(first, "First should be present.");
    }

    @Test
    @DisplayName("꺼낼 때마다 새 리스 토큰이 나온다 — second Pull Has Lease Token")
    void secondPullHasLeaseToken() {
        final LeaseToken second;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        second = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0)).token();
        Assertions.assertNotNull(second, "Second should be present.");
    }

    @Test
    @DisplayName("꺼낼 때마다 새 리스 토큰이 나온다 — consecutive Pulls Have Distinct Lease Tokens")
    void consecutivePullsHaveDistinctLeaseTokens() {
        final LeaseToken first;
        final LeaseToken second;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        first = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0)).token();
        second = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0)).token();
        Assertions.assertNotEquals(first, second, "Second should differ from the unexpected value.");
    }

    @Test
    @DisplayName("리스가 만료된 뒤 같은 큐에서 다시 꺼내도 새 리스 토큰이 나온다 — expired Message Is Redelivered")
    void expiredMessageIsRedelivered() {
        final PullResult again;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        again = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)));
        Assertions.assertEquals(1, again.messages().size(), "Size should match the expected value.");
    }

    @Test
    @DisplayName("리스가 만료된 뒤 같은 큐에서 다시 꺼내도 새 리스 토큰이 나온다 — expired Message Receives New Lease Token")
    void expiredMessageReceivesNewLeaseToken() {
        final LeaseToken first;
        final PullResult again;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        first = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0)).token();
        again = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)));
        Assertions.assertNotEquals(first, again.token(), "Token should differ from the unexpected value.");
    }

    @Test
    @DisplayName("리스 기한 정확히에는 다시 꺼낼 수 있고 1ns 앞에는 꺼낼 수 없다 — lease Cannot Be Pulled Before Deadline")
    void leaseCannotBePulledBeforeDeadline() {
        final Instant deadline;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        deadline = T0.plus(LEASE);
        Assertions.assertTrue(
                this.storage
                        .pull("q", 1, LEASE, InstantSource.fixed(deadline.minusNanos(1L)))
                        .messages()
                        .isEmpty(),
                "Messages should be empty.");
    }

    @Test
    @DisplayName("리스 기한 정확히에는 다시 꺼낼 수 있고 1ns 앞에는 꺼낼 수 없다 — lease Can Be Pulled At Deadline")
    void leaseCanBePulledAtDeadline() {
        final Instant deadline;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        deadline = T0.plus(LEASE);
        this.storage.pull("q", 1, LEASE, InstantSource.fixed(deadline.minusNanos(1L)));
        Assertions.assertEquals(
                1,
                this.storage
                        .pull("q", 1, LEASE, InstantSource.fixed(deadline))
                        .messages()
                        .size(),
                "Size should match the expected value.");
    }

    @Test
    @DisplayName("메시지가 전부 낡은 연장도 기한은 now 더하기 d이고 메시지별 결과는 STALE이다 — stale Extension Reports Calculated Deadline")
    void staleExtensionReportsCalculatedDeadline() {
        final PullResult pulled;
        final MessageId id;
        final Instant now;
        final Duration d;
        final Extended extended;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        pulled = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        id = pulled.messages().getFirst().id();
        this.storage.settle(
                requireNonNull(pulled.token()), List.of(new Disposition(id, Kind.ACK)), InstantSource.fixed(T0));
        now = T0.plusSeconds(1L);
        d = Duration.ofSeconds(30L);
        extended = this.storage.extend(requireNonNull(pulled.token()), List.of(id), d, InstantSource.fixed(now));
        Assertions.assertEquals(
                now.plus(d), extended.leaseDeadline(), "Lease deadline should match the expected value.");
    }

    @Test
    @DisplayName("메시지가 전부 낡은 연장도 기한은 now 더하기 d이고 메시지별 결과는 STALE이다 — stale Extension Reports Stale Results")
    void staleExtensionReportsStaleResults() {
        final PullResult pulled;
        final MessageId id;
        final Instant now;
        final Duration d;
        final Extended extended;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        pulled = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        id = pulled.messages().getFirst().id();
        this.storage.settle(
                requireNonNull(pulled.token()), List.of(new Disposition(id, Kind.ACK)), InstantSource.fixed(T0));
        now = T0.plusSeconds(1L);
        d = Duration.ofSeconds(30L);
        extended = this.storage.extend(requireNonNull(pulled.token()), List.of(id), d, InstantSource.fixed(now));
        Assertions.assertEquals(
                List.of(new Result(id, Outcome.STALE)), extended.results(), "Results should match the expected value.");
    }

    @Test
    @DisplayName("단일 활성 큐에서 다른 청크가 꺼낸 뒤 늦게 도착한 연장은 만료된 리스를 되살리지 못한다 — check 1")
    void
            inASingleActiveQueueAnExtensionThatArrivesLateAfterAnotherChunkHasBeenDequeuedCannotReviveAnExpiredLeaseCheck1() {
        final PullResult first;
        final MessageId a;
        final MessageId b;
        final PullResult second;
        final MessageId assertionValue1Argument2;
        final Extended late;
        this.storage.declare("q", QueueOptions.defaults().singleActiveConsumer(true));
        this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        first = this.storage.pull("q", 2, LEASE, InstantSource.fixed(T0));
        a = first.messages().get(0).id();
        b = first.messages().get(1).id();
        second = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)));
        assertionValue1Argument2 = second.messages().getFirst().id();
        Assertions.assertEquals(a, assertionValue1Argument2, "Message ID should match the expected value.");
        late = this.storage.extend(
                requireNonNull(first.token()), List.of(a, b), LEASE, InstantSource.fixed(T0.plusSeconds(12L)));
        evaluate(List.of(new Result(a, Outcome.STALE), new Result(b, Outcome.STALE)));
        evaluate(late.results());
        evaluate(new QueueCounts(0L, 2L, 0L));
        evaluate(this.storage.pull(
                "q", 2, LEASE, InstantSource.fixed(T0.plus(LEASE).plus(LEASE))));
    }

    @Test
    @DisplayName("단일 활성 큐에서 다른 청크가 꺼낸 뒤 늦게 도착한 연장은 만료된 리스를 되살리지 못한다 — check 2")
    void
            inASingleActiveQueueAnExtensionThatArrivesLateAfterAnotherChunkHasBeenDequeuedCannotReviveAnExpiredLeaseCheck2() {
        final PullResult first;
        final MessageId a;
        final MessageId b;
        final Extended late;
        final List<Result> assertionValue2Argument1;
        final List<Result> assertionValue2Argument2;
        this.storage.declare("q", QueueOptions.defaults().singleActiveConsumer(true));
        this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        first = this.storage.pull("q", 2, LEASE, InstantSource.fixed(T0));
        a = first.messages().get(0).id();
        b = first.messages().get(1).id();
        evaluate(this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE))));
        late = this.storage.extend(
                requireNonNull(first.token()), List.of(a, b), LEASE, InstantSource.fixed(T0.plusSeconds(12L)));
        assertionValue2Argument1 = List.of(new Result(a, Outcome.STALE), new Result(b, Outcome.STALE));
        assertionValue2Argument2 = late.results();
        Assertions.assertEquals(
                assertionValue2Argument1, assertionValue2Argument2, "Results should match the expected value.");
        evaluate(new QueueCounts(0L, 2L, 0L));
        evaluate(this.storage.pull(
                "q", 2, LEASE, InstantSource.fixed(T0.plus(LEASE).plus(LEASE))));
    }

    @Test
    @DisplayName("단일 활성 큐에서 다른 청크가 꺼낸 뒤 늦게 도착한 연장은 만료된 리스를 되살리지 못한다 — check 3")
    void
            inASingleActiveQueueAnExtensionThatArrivesLateAfterAnotherChunkHasBeenDequeuedCannotReviveAnExpiredLeaseCheck3() {
        final PullResult first;
        final MessageId a;
        final MessageId b;
        final Extended late;
        final QueueCounts assertionValue3Argument1;
        final QueueCounts assertionValue3Argument2;
        this.storage.declare("q", QueueOptions.defaults().singleActiveConsumer(true));
        this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        first = this.storage.pull("q", 2, LEASE, InstantSource.fixed(T0));
        a = first.messages().get(0).id();
        b = first.messages().get(1).id();
        evaluate(this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE))));
        late = this.storage.extend(
                requireNonNull(first.token()), List.of(a, b), LEASE, InstantSource.fixed(T0.plusSeconds(12L)));
        evaluate(List.of(new Result(a, Outcome.STALE), new Result(b, Outcome.STALE)));
        evaluate(late.results());
        assertionValue3Argument1 = new QueueCounts(0L, 2L, 0L);
        assertionValue3Argument2 = this.storage.counts("q");
        Assertions.assertEquals(
                assertionValue3Argument1, assertionValue3Argument2, "Counts should match the expected value.");
        evaluate(this.storage.pull(
                "q", 2, LEASE, InstantSource.fixed(T0.plus(LEASE).plus(LEASE))));
    }

    @Test
    @DisplayName("단일 활성 큐에서 다른 청크가 꺼낸 뒤 늦게 도착한 연장은 만료된 리스를 되살리지 못한다 — check 4")
    void
            inASingleActiveQueueAnExtensionThatArrivesLateAfterAnotherChunkHasBeenDequeuedCannotReviveAnExpiredLeaseCheck4() {
        final PullResult first;
        final MessageId a;
        final MessageId b;
        final Extended late;
        final PullResult third;
        final List<MessageId> assertionValue4Argument1;
        final List<MessageId> assertionValue4Argument2;
        this.storage.declare("q", QueueOptions.defaults().singleActiveConsumer(true));
        this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        first = this.storage.pull("q", 2, LEASE, InstantSource.fixed(T0));
        a = first.messages().get(0).id();
        b = first.messages().get(1).id();
        evaluate(this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE))));
        late = this.storage.extend(
                requireNonNull(first.token()), List.of(a, b), LEASE, InstantSource.fixed(T0.plusSeconds(12L)));
        evaluate(List.of(new Result(a, Outcome.STALE), new Result(b, Outcome.STALE)));
        evaluate(late.results());
        evaluate(new QueueCounts(0L, 2L, 0L));
        third = this.storage.pull(
                "q", 2, LEASE, InstantSource.fixed(T0.plus(LEASE).plus(LEASE)));
        assertionValue4Argument1 = List.of(a, b);
        assertionValue4Argument2 = third.messages().stream().map(Message::id).toList();
        Assertions.assertEquals(
                assertionValue4Argument1, assertionValue4Argument2, "Messages should match the expected value.");
    }

    @Test
    @DisplayName("단일 활성 큐에서 둘째 청크가 정산한 뒤에 도착한 연장도 만료된 리스를 되살리지 못한다 — check 1")
    void
            anExtensionThatArrivesAfterTheSecondChunkHasBeenSettledInASingleActiveQueueAlsoCannotReviveAnExpiredLeaseCheck1() {
        final PullResult first;
        final MessageId a;
        final MessageId b;
        final PullResult second;
        final Extended late;
        final List<Result> assertionValue1Argument1;
        final List<Result> assertionValue1Argument2;
        this.storage.declare("q", QueueOptions.defaults().singleActiveConsumer(true));
        this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        first = this.storage.pull("q", 2, LEASE, InstantSource.fixed(T0));
        a = first.messages().get(0).id();
        b = first.messages().get(1).id();
        second = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)));
        this.storage.settle(
                requireNonNull(second.token()),
                List.of(new Disposition(a, Kind.ACK)),
                InstantSource.fixed(T0.plusSeconds(11L)));
        late = this.storage.extend(
                requireNonNull(first.token()), List.of(b), LEASE, InstantSource.fixed(T0.plusSeconds(12L)));
        assertionValue1Argument1 = List.of(new Result(b, Outcome.STALE));
        assertionValue1Argument2 = late.results();
        Assertions.assertEquals(
                assertionValue1Argument1, assertionValue1Argument2, "Results should match the expected value.");
        evaluate(new QueueCounts(0L, 1L, 0L));
        evaluate(this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(15L))));
    }

    @Test
    @DisplayName("단일 활성 큐에서 둘째 청크가 정산한 뒤에 도착한 연장도 만료된 리스를 되살리지 못한다 — check 2")
    void
            anExtensionThatArrivesAfterTheSecondChunkHasBeenSettledInASingleActiveQueueAlsoCannotReviveAnExpiredLeaseCheck2() {
        final PullResult first;
        final MessageId a;
        final MessageId b;
        final PullResult second;
        final Extended late;
        final QueueCounts assertionValue2Argument1;
        final QueueCounts assertionValue2Argument2;
        this.storage.declare("q", QueueOptions.defaults().singleActiveConsumer(true));
        this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        first = this.storage.pull("q", 2, LEASE, InstantSource.fixed(T0));
        a = first.messages().get(0).id();
        b = first.messages().get(1).id();
        second = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)));
        this.storage.settle(
                requireNonNull(second.token()),
                List.of(new Disposition(a, Kind.ACK)),
                InstantSource.fixed(T0.plusSeconds(11L)));
        late = this.storage.extend(
                requireNonNull(first.token()), List.of(b), LEASE, InstantSource.fixed(T0.plusSeconds(12L)));
        evaluate(List.of(new Result(b, Outcome.STALE)));
        evaluate(late.results());
        assertionValue2Argument1 = new QueueCounts(0L, 1L, 0L);
        assertionValue2Argument2 = this.storage.counts("q");
        Assertions.assertEquals(
                assertionValue2Argument1, assertionValue2Argument2, "Counts should match the expected value.");
        evaluate(this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(15L))));
    }

    @Test
    @DisplayName("단일 활성 큐에서 둘째 청크가 정산한 뒤에 도착한 연장도 만료된 리스를 되살리지 못한다 — check 3")
    void
            anExtensionThatArrivesAfterTheSecondChunkHasBeenSettledInASingleActiveQueueAlsoCannotReviveAnExpiredLeaseCheck3() {
        final PullResult first;
        final MessageId a;
        final MessageId b;
        final PullResult second;
        final Extended late;
        final PullResult third;
        final List<MessageId> assertionValue3Argument1;
        final List<MessageId> assertionValue3Argument2;
        this.storage.declare("q", QueueOptions.defaults().singleActiveConsumer(true));
        this.storage.publish("q", List.of(message(1), message(2)), InstantSource.fixed(T0));
        first = this.storage.pull("q", 2, LEASE, InstantSource.fixed(T0));
        a = first.messages().get(0).id();
        b = first.messages().get(1).id();
        second = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)));
        this.storage.settle(
                requireNonNull(second.token()),
                List.of(new Disposition(a, Kind.ACK)),
                InstantSource.fixed(T0.plusSeconds(11L)));
        late = this.storage.extend(
                requireNonNull(first.token()), List.of(b), LEASE, InstantSource.fixed(T0.plusSeconds(12L)));
        evaluate(List.of(new Result(b, Outcome.STALE)));
        evaluate(late.results());
        evaluate(new QueueCounts(0L, 1L, 0L));
        third = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(15L)));
        assertionValue3Argument1 = List.of(b);
        assertionValue3Argument2 = third.messages().stream().map(Message::id).toList();
        Assertions.assertEquals(
                assertionValue3Argument1, assertionValue3Argument2, "Messages should match the expected value.");
    }

    @Test
    @DisplayName("단일 활성 큐에서 상한에 막혀 옮겨지지 못한 소진 메시지도 늦은 연장이 되살리지 못한다 — check 1")
    void
            evenExpiredMessagesThatCouldNotBeMovedDueToReachingTheUpperLimitInASingleActiveQueueCannotBeRevivedByALateExtensionCheck1() {
        final int cap;
        final List<OutgoingMessage> batch;
        final PullResult first;
        final List<MessageId> ids;
        final boolean assertionValue1Argument1;
        final Extended late;
        final PullResult third;
        cap = 100;
        this.storage.declare("dead", QueueOptions.defaults());
        this.storage.declare(
                "q", QueueOptions.defaults().maxDeliveries(1, "dead").singleActiveConsumer(true));
        batch = new ArrayList<>();
        for (int i = 0; i < cap + 1; i++) {
            batch.add(message(i));
        }
        this.storage.publish("q", batch, InstantSource.fixed(T0));
        first = this.storage.pull("q", cap + 1, LEASE, InstantSource.fixed(T0));
        ids = first.messages().stream().map(Message::id).toList();
        assertionValue1Argument1 = this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)))
                .deadLettersRemain();
        Assertions.assertTrue(assertionValue1Argument1, "Dead letters should remain.");
        late = this.storage.extend(requireNonNull(first.token()), ids, LEASE, InstantSource.fixed(T0.plusSeconds(12L)));
        evaluate(late.results().stream().allMatch(r -> r.outcome() == Outcome.STALE));
        third = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(15L)));
        evaluate(third.deadLettersRemain());
        evaluate(new QueueCounts(0L, 0L, 0L));
    }

    @Test
    @DisplayName("단일 활성 큐에서 상한에 막혀 옮겨지지 못한 소진 메시지도 늦은 연장이 되살리지 못한다 — check 2")
    void
            evenExpiredMessagesThatCouldNotBeMovedDueToReachingTheUpperLimitInASingleActiveQueueCannotBeRevivedByALateExtensionCheck2() {
        final int cap;
        final List<OutgoingMessage> batch;
        final PullResult first;
        final List<MessageId> ids;
        final Extended late;
        final boolean assertionValue2Argument1;
        final PullResult third;
        cap = 100;
        this.storage.declare("dead", QueueOptions.defaults());
        this.storage.declare(
                "q", QueueOptions.defaults().maxDeliveries(1, "dead").singleActiveConsumer(true));
        batch = new ArrayList<>();
        for (int i = 0; i < cap + 1; i++) {
            batch.add(message(i));
        }
        this.storage.publish("q", batch, InstantSource.fixed(T0));
        first = this.storage.pull("q", cap + 1, LEASE, InstantSource.fixed(T0));
        ids = first.messages().stream().map(Message::id).toList();
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)))
                .deadLettersRemain());
        late = this.storage.extend(requireNonNull(first.token()), ids, LEASE, InstantSource.fixed(T0.plusSeconds(12L)));
        assertionValue2Argument1 = late.results().stream().allMatch(r -> r.outcome() == Outcome.STALE);
        Assertions.assertTrue(assertionValue2Argument1, "All late settlements should be stale.");
        third = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(15L)));
        evaluate(third.deadLettersRemain());
        evaluate(new QueueCounts(0L, 0L, 0L));
    }

    @Test
    @DisplayName("단일 활성 큐에서 상한에 막혀 옮겨지지 못한 소진 메시지도 늦은 연장이 되살리지 못한다 — check 3")
    void
            evenExpiredMessagesThatCouldNotBeMovedDueToReachingTheUpperLimitInASingleActiveQueueCannotBeRevivedByALateExtensionCheck3() {
        final int cap;
        final List<OutgoingMessage> batch;
        final PullResult first;
        final List<MessageId> ids;
        final Extended late;
        final PullResult third;
        final boolean assertionValue3Argument1;
        cap = 100;
        this.storage.declare("dead", QueueOptions.defaults());
        this.storage.declare(
                "q", QueueOptions.defaults().maxDeliveries(1, "dead").singleActiveConsumer(true));
        batch = new ArrayList<>();
        for (int i = 0; i < cap + 1; i++) {
            batch.add(message(i));
        }
        this.storage.publish("q", batch, InstantSource.fixed(T0));
        first = this.storage.pull("q", cap + 1, LEASE, InstantSource.fixed(T0));
        ids = first.messages().stream().map(Message::id).toList();
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)))
                .deadLettersRemain());
        late = this.storage.extend(requireNonNull(first.token()), ids, LEASE, InstantSource.fixed(T0.plusSeconds(12L)));
        evaluate(late.results().stream().allMatch(r -> r.outcome() == Outcome.STALE));
        third = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(15L)));
        assertionValue3Argument1 = third.deadLettersRemain();
        Assertions.assertFalse(assertionValue3Argument1, "No dead letters should remain.");
        evaluate(new QueueCounts(0L, 0L, 0L));
    }

    @Test
    @DisplayName("단일 활성 큐에서 상한에 막혀 옮겨지지 못한 소진 메시지도 늦은 연장이 되살리지 못한다 — check 4")
    void
            evenExpiredMessagesThatCouldNotBeMovedDueToReachingTheUpperLimitInASingleActiveQueueCannotBeRevivedByALateExtensionCheck4() {
        final int cap;
        final List<OutgoingMessage> batch;
        final PullResult first;
        final List<MessageId> ids;
        final Extended late;
        final PullResult third;
        final QueueCounts assertionValue4Argument1;
        final QueueCounts assertionValue4Argument2;
        cap = 100;
        this.storage.declare("dead", QueueOptions.defaults());
        this.storage.declare(
                "q", QueueOptions.defaults().maxDeliveries(1, "dead").singleActiveConsumer(true));
        batch = new ArrayList<>();
        for (int i = 0; i < cap + 1; i++) {
            batch.add(message(i));
        }
        this.storage.publish("q", batch, InstantSource.fixed(T0));
        first = this.storage.pull("q", cap + 1, LEASE, InstantSource.fixed(T0));
        ids = first.messages().stream().map(Message::id).toList();
        evaluate(this.storage
                .pull("q", 1, LEASE, InstantSource.fixed(T0.plus(LEASE)))
                .deadLettersRemain());
        late = this.storage.extend(requireNonNull(first.token()), ids, LEASE, InstantSource.fixed(T0.plusSeconds(12L)));
        evaluate(late.results().stream().allMatch(r -> r.outcome() == Outcome.STALE));
        third = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0.plusSeconds(15L)));
        evaluate(third.deadLettersRemain());
        assertionValue4Argument1 = new QueueCounts(0L, 0L, 0L);
        assertionValue4Argument2 = this.storage.counts("q");
        Assertions.assertEquals(
                assertionValue4Argument1, assertionValue4Argument2, "Counts should match the expected value.");
    }

    @Test
    @DisplayName("일반 큐는 기한이 지났어도 아무도 다시 꺼내지 않았다면 연장이 OK이고 리스를 되살린다 — expired General Queue Extension Succeeds")
    void expiredGeneralQueueExtensionSucceeds() {
        final PullResult pulled;
        final MessageId id;
        final Instant now;
        final Extended extended;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        pulled = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        id = pulled.messages().getFirst().id();
        now = T0.plus(LEASE).plusSeconds(5L);
        extended = this.storage.extend(requireNonNull(pulled.token()), List.of(id), LEASE, InstantSource.fixed(now));
        Assertions.assertEquals(
                List.of(new Result(id, Outcome.OK)), extended.results(), "Results should match the expected value.");
    }

    @Test
    @DisplayName("일반 큐는 기한이 지났어도 아무도 다시 꺼내지 않았다면 연장이 OK이고 리스를 되살린다 — expired General Queue Extension Restores Lease")
    void expiredGeneralQueueExtensionRestoresLease() {
        final PullResult pulled;
        final MessageId id;
        final Instant now;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        pulled = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        id = pulled.messages().getFirst().id();
        now = T0.plus(LEASE).plusSeconds(5L);
        this.storage.extend(requireNonNull(pulled.token()), List.of(id), LEASE, InstantSource.fixed(now));
        Assertions.assertEquals(1L, this.storage.counts("q").leased(), "Leased should match the expected value.");
    }

    @Test
    @DisplayName("단일 활성 큐의 연장은 기한 정확히에는 STALE이고 1ns 앞에는 OK다 — single Active Extension Succeeds Just Before Deadline")
    void singleActiveExtensionSucceedsJustBeforeDeadline() {
        final PullResult pulled;
        final MessageId id;
        final Instant justBefore;
        final Extended before;
        this.storage.declare("q", QueueOptions.defaults().singleActiveConsumer(true));
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        pulled = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        id = pulled.messages().getFirst().id();
        justBefore = T0.plus(LEASE).minusNanos(1L);
        before = this.storage.extend(
                requireNonNull(pulled.token()), List.of(id), LEASE, InstantSource.fixed(justBefore));
        Assertions.assertEquals(
                List.of(new Result(id, Outcome.OK)), before.results(), "Results should match the expected value.");
    }

    @Test
    @DisplayName("단일 활성 큐의 연장은 기한 정확히에는 STALE이고 1ns 앞에는 OK다 — single Active Extension Is Stale At Deadline")
    void singleActiveExtensionIsStaleAtDeadline() {
        final PullResult pulled;
        final MessageId id;
        final Instant justBefore;
        final Extended before;
        final Extended exactly;
        this.storage.declare("q", QueueOptions.defaults().singleActiveConsumer(true));
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        pulled = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        id = pulled.messages().getFirst().id();
        justBefore = T0.plus(LEASE).minusNanos(1L);
        before = this.storage.extend(
                requireNonNull(pulled.token()), List.of(id), LEASE, InstantSource.fixed(justBefore));
        exactly = this.storage.extend(
                requireNonNull(pulled.token()), List.of(id), LEASE, InstantSource.fixed(before.leaseDeadline()));
        Assertions.assertEquals(
                List.of(new Result(id, Outcome.STALE)), exactly.results(), "Results should match the expected value.");
    }
}
