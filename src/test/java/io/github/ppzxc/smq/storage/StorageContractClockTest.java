package io.github.ppzxc.smq.storage;

import static io.github.ppzxc.smq.CallResults.evaluate;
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
import io.github.ppzxc.smq.storage.testing.LeaseReferenceModel;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

abstract class StorageContractClockTest {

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
    @DisplayName("발행은 lock 안에서 시각을 읽는다 — check 1")
    void publishReadsTheClockInsideTheLockCheck1() throws ExecutionException, InterruptedException, TimeoutException {
        final boolean assertionValue1Argument1;
        this.storage.declare("q", QueueOptions.defaults());
        this.afterLockWait(clock -> {
            this.storage.publish(
                    "q",
                    List.of(new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of(), Duration.ofSeconds(5L))),
                    clock);
            return null;
        });
        assertionValue1Argument1 = this.storage
                .pull("q", 10, LEASE, InstantSource.fixed(T0.plusSeconds(64L)))
                .messages()
                .isEmpty();
        Assertions.assertTrue(assertionValue1Argument1, "Messages should be empty.");
        evaluate(T0.plusSeconds(60L));
        evaluate(this.storage
                .pull("q", 10, LEASE, InstantSource.fixed(T0.plusSeconds(65L)))
                .messages()
                .getLast()
                .publishedAt());
    }

    @Test
    @DisplayName("발행은 lock 안에서 시각을 읽는다 — check 2")
    void publishReadsTheClockInsideTheLockCheck2() throws ExecutionException, InterruptedException, TimeoutException {
        final Instant assertionValue2Argument1;
        final Instant assertionValue2Argument2;
        this.storage.declare("q", QueueOptions.defaults());
        this.afterLockWait(clock -> {
            this.storage.publish(
                    "q",
                    List.of(new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of(), Duration.ofSeconds(5L))),
                    clock);
            return null;
        });
        evaluate(this.storage
                .pull("q", 10, LEASE, InstantSource.fixed(T0.plusSeconds(64L)))
                .messages()
                .isEmpty());
        assertionValue2Argument1 = T0.plusSeconds(60L);
        assertionValue2Argument2 = this.storage
                .pull("q", 10, LEASE, InstantSource.fixed(T0.plusSeconds(65L)))
                .messages()
                .getLast()
                .publishedAt();
        Assertions.assertEquals(
                assertionValue2Argument1, assertionValue2Argument2, "Published at should match the expected value.");
    }

    @Test
    @DisplayName("꺼내기는 lock 안에서 시각을 읽는다")
    void theFetchOperationReadsTheTimestampWithinTheLock()
            throws ExecutionException, InterruptedException, TimeoutException {
        final PullResult result;
        this.storage.declare("q", QueueOptions.defaults());
        this.storage.publish("q", List.of(message(1)), InstantSource.fixed(T0));
        result = this.afterLockWait(clock -> this.storage.pull("q", 1, LEASE, clock));
        Assertions.assertEquals(
                T0.plusSeconds(70L), result.leaseDeadline(), "Lease deadline should match the expected value.");
    }

    @Test
    @DisplayName("가상 시계 명령열은 독립 리스 모델과 만료 정각에도 일치한다 — check 1")
    void theVirtualClockCommandQueueAlsoMatchesTheIndependentLeaseModelAndTheExactExpirationTimeCheck1() {
        final LeaseReferenceModel model;
        final List<MessageId> published;
        final PullResult oldLease;
        final LeaseReferenceModel.ExpectedPull expectedOld;
        final List<MessageId> assertionValue1Argument1;
        final List<MessageId> assertionValue1Argument2;
        final Instant oldDeadline;
        final Instant atDeadline;
        final PullResult redelivery;
        final LeaseReferenceModel.ExpectedPull expectedRedelivery;
        this.storage.declare("q", QueueOptions.defaults());
        model = new LeaseReferenceModel();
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
        final LeaseReferenceModel model;
        final List<MessageId> published;
        final PullResult oldLease;
        final LeaseReferenceModel.ExpectedPull expectedOld;
        final Instant oldDeadline;
        final QueueCounts assertionValue2Argument1;
        final QueueCounts assertionValue2Argument2;
        final Instant atDeadline;
        final PullResult redelivery;
        final LeaseReferenceModel.ExpectedPull expectedRedelivery;
        this.storage.declare("q", QueueOptions.defaults());
        model = new LeaseReferenceModel();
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
        final LeaseReferenceModel model;
        final List<MessageId> published;
        final PullResult oldLease;
        final LeaseReferenceModel.ExpectedPull expectedOld;
        final Instant oldDeadline;
        final Instant atDeadline;
        final PullResult redelivery;
        final LeaseReferenceModel.ExpectedPull expectedRedelivery;
        final List<MessageId> assertionValue3Argument1;
        final List<MessageId> assertionValue3Argument2;
        this.storage.declare("q", QueueOptions.defaults());
        model = new LeaseReferenceModel();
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
        final LeaseReferenceModel model;
        final List<MessageId> published;
        final PullResult oldLease;
        final LeaseReferenceModel.ExpectedPull expectedOld;
        final Instant oldDeadline;
        final Instant atDeadline;
        final PullResult redelivery;
        final LeaseReferenceModel.ExpectedPull expectedRedelivery;
        final QueueCounts assertionValue4Argument1;
        final QueueCounts assertionValue4Argument2;
        this.storage.declare("q", QueueOptions.defaults());
        model = new LeaseReferenceModel();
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
        final LeaseReferenceModel model;
        final List<MessageId> published;
        final PullResult oldLease;
        final LeaseReferenceModel.ExpectedPull expectedOld;
        final Instant oldDeadline;
        final Instant atDeadline;
        final PullResult redelivery;
        final LeaseReferenceModel.ExpectedPull expectedRedelivery;
        final Outcome assertionValue5Argument2;
        this.storage.declare("q", QueueOptions.defaults());
        model = new LeaseReferenceModel();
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
        final LeaseReferenceModel model;
        final List<MessageId> published;
        final PullResult oldLease;
        final LeaseReferenceModel.ExpectedPull expectedOld;
        final Instant oldDeadline;
        final Instant atDeadline;
        final PullResult redelivery;
        final LeaseReferenceModel.ExpectedPull expectedRedelivery;
        final List<Result> stale;
        final Outcome assertionValue6Argument2;
        this.storage.declare("q", QueueOptions.defaults());
        model = new LeaseReferenceModel();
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
        final LeaseReferenceModel model;
        final List<MessageId> published;
        final PullResult oldLease;
        final LeaseReferenceModel.ExpectedPull expectedOld;
        final Instant oldDeadline;
        final Instant atDeadline;
        final PullResult redelivery;
        final LeaseReferenceModel.ExpectedPull expectedRedelivery;
        final Outcome assertionValue7Argument2;
        this.storage.declare("q", QueueOptions.defaults());
        model = new LeaseReferenceModel();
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
        final LeaseReferenceModel model;
        final List<MessageId> published;
        final PullResult oldLease;
        final LeaseReferenceModel.ExpectedPull expectedOld;
        final Instant oldDeadline;
        final Instant atDeadline;
        final PullResult redelivery;
        final LeaseReferenceModel.ExpectedPull expectedRedelivery;
        final List<Result> current;
        final Outcome assertionValue8Argument2;
        this.storage.declare("q", QueueOptions.defaults());
        model = new LeaseReferenceModel();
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
        final LeaseReferenceModel model;
        final List<MessageId> published;
        final PullResult oldLease;
        final LeaseReferenceModel.ExpectedPull expectedOld;
        final Instant oldDeadline;
        final Instant atDeadline;
        final PullResult redelivery;
        final LeaseReferenceModel.ExpectedPull expectedRedelivery;
        final QueueCounts assertionValue9Argument1;
        final QueueCounts assertionValue9Argument2;
        this.storage.declare("q", QueueOptions.defaults());
        model = new LeaseReferenceModel();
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
        final LeaseReferenceModel model;
        final List<MessageId> published;
        final PullResult oldLease;
        final LeaseReferenceModel.ExpectedPull expectedOld;
        final Instant oldDeadline;
        final Instant atDeadline;
        final PullResult redelivery;
        final LeaseReferenceModel.ExpectedPull expectedRedelivery;
        final PullResult finalPull;
        final List<MessageId> assertionValue10Argument1;
        final List<MessageId> assertionValue10Argument2;
        this.storage.declare("q", QueueOptions.defaults());
        model = new LeaseReferenceModel();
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
    @DisplayName("정산은 lock 안에서 시각을 읽는다 — check 1")
    void settlementReadsTheTimestampWithinTheLockCheck1()
            throws ExecutionException, InterruptedException, TimeoutException {
        final MessageId id;
        final PullResult pulled;
        final boolean assertionValue1Argument1;
        this.storage.declare("q", QueueOptions.defaults());
        id = this.storage
                .publish("q", List.of(message(1)), InstantSource.fixed(T0))
                .getFirst();
        pulled = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        this.afterLockWait(clock -> this.storage.settle(
                requireNonNull(pulled.token()),
                List.of(new Disposition(id, Kind.NACK, Duration.ofSeconds(5L))),
                clock));
        assertionValue1Argument1 = this.storage
                .pull("q", 10, LEASE, InstantSource.fixed(T0.plusSeconds(64L)))
                .messages()
                .isEmpty();
        Assertions.assertTrue(assertionValue1Argument1, "Messages should be empty.");
        evaluate(this.storage
                .pull("q", 10, LEASE, InstantSource.fixed(T0.plusSeconds(65L)))
                .messages()
                .getFirst()
                .id());
    }

    @Test
    @DisplayName("정산은 lock 안에서 시각을 읽는다 — check 2")
    void settlementReadsTheTimestampWithinTheLockCheck2()
            throws ExecutionException, InterruptedException, TimeoutException {
        final MessageId id;
        final PullResult pulled;
        final MessageId assertionValue2Argument2;
        this.storage.declare("q", QueueOptions.defaults());
        id = this.storage
                .publish("q", List.of(message(1)), InstantSource.fixed(T0))
                .getFirst();
        pulled = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        this.afterLockWait(clock -> this.storage.settle(
                requireNonNull(pulled.token()),
                List.of(new Disposition(id, Kind.NACK, Duration.ofSeconds(5L))),
                clock));
        evaluate(this.storage
                .pull("q", 10, LEASE, InstantSource.fixed(T0.plusSeconds(64L)))
                .messages()
                .isEmpty());
        assertionValue2Argument2 = this.storage
                .pull("q", 10, LEASE, InstantSource.fixed(T0.plusSeconds(65L)))
                .messages()
                .getFirst()
                .id();
        Assertions.assertEquals(id, assertionValue2Argument2, "Message ID should match the expected value.");
    }

    @Test
    @DisplayName("연장은 lock 안에서 시각을 읽는다")
    void extensionReadsTheTimestampWithinTheLock() throws ExecutionException, InterruptedException, TimeoutException {
        final MessageId id;
        final PullResult pulled;
        final Extended extended;
        this.storage.declare("q", QueueOptions.defaults());
        id = this.storage
                .publish("q", List.of(message(1)), InstantSource.fixed(T0))
                .getFirst();
        pulled = this.storage.pull("q", 1, LEASE, InstantSource.fixed(T0));
        extended = this.afterLockWait(
                clock -> this.storage.extend(requireNonNull(pulled.token()), List.of(id), LEASE, clock));
        Assertions.assertEquals(
                T0.plusSeconds(60L).plus(LEASE),
                extended.leaseDeadline(),
                "Lease deadline should match the expected value.");
    }

    private <T> T afterLockWait(final Function<InstantSource, T> operation)
            throws ExecutionException, InterruptedException, TimeoutException {
        final CountDownLatch locked;
        final CountDownLatch release;
        final AtomicInteger reads;
        locked = new CountDownLatch(1);
        release = new CountDownLatch(1);
        reads = new AtomicInteger();
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            final Future<?> holder;
            final CountDownLatch started;
            final Future<T> result;
            final T value;
            holder = executor.submit(() -> this.storage.publish("q", List.of(), () -> {
                locked.countDown();
                Uncheck.await(release);
                return T0;
            }));
            Assertions.assertTrue(
                    locked.await(5L, TimeUnit.SECONDS), "The operation should complete before the timeout.");
            started = new CountDownLatch(1);
            result = executor.submit(() -> {
                started.countDown();
                return operation.apply(() -> {
                    reads.incrementAndGet();
                    return T0.plusSeconds(60L);
                });
            });
            try {
                Assertions.assertTrue(
                        started.await(5L, TimeUnit.SECONDS), "The operation should complete before the timeout.");
                Assertions.assertThrows(
                        TimeoutException.class,
                        () -> result.get(100L, TimeUnit.MILLISECONDS),
                        "Get should throw TimeoutException.");
                Assertions.assertEquals(0, reads.get(), "Reads should match the expected value.");
            } finally {
                release.countDown();
            }
            holder.get(5L, TimeUnit.SECONDS);
            value = result.get(5L, TimeUnit.SECONDS);
            Assertions.assertTrue(reads.get() > 0, "Reads should be greater than 0.");
            return value;
        }
    }
}
