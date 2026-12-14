package io.github.ppzxc.smq;

import io.github.ppzxc.smq.testing.ClosedOperation;
import io.github.ppzxc.smq.testing.InvalidPull;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

@Timeout(60L)
@SuppressWarnings("PMD.CyclomaticComplexity")
abstract class SmqConformanceQueueTest extends SmqConformanceFixture {

    private static long invalidBatchQueueCount(final Queue queue) {
        final List<OutgoingMessage> batch;
        batch = new ArrayList<>();
        batch.add(msg("a"));
        batch.add(null);
        batch.add(msg("c"));
        try {
            queue.publish(batch);
            return Long.MAX_VALUE;
        } catch (RuntimeException expected) {
            if (!(expected instanceof NullPointerException)) {
                throw expected;
            }
            return queue.counts().ready();
        }
    }

    @Test
    @DisplayName("닫힌 뒤 큐 선언은 실패한다")
    void queueDeclarationFailsAfterClosing() {
        try (Smq smq = this.open()) {
            smq.close();
            Assertions.assertThrows(
                    IllegalStateException.class,
                    () -> smq.declare("q", QueueOptions.defaults()),
                    "Declare should throw IllegalStateException.");
        }
    }

    @ParameterizedTest
    @EnumSource(ClosedOperation.class)
    @DisplayName("닫힌 뒤 조회와 큐 연산은 실패한다")
    void afterClosingQueryAndQueueOperationsFail(final ClosedOperation operation) throws Exception {
        final Queue q;
        final Chunk chunk;
        final Chunk empty;
        final Executable call;
        final Class<? extends RuntimeException> expected;
        try (Smq smq = this.open()) {
            q = smq.declare("q", QueueOptions.defaults());
            q.publish(msg("a"));
            chunk = q.pull(1, Duration.ZERO);
            empty = q.pull(1, Duration.ZERO);
            smq.close();
            call = switch (operation) {
                case QUEUE -> () -> smq.queue("q");
                case DELETE -> () -> smq.delete("q");
                case SNAPSHOT -> () -> smq.snapshot(this.dir.resolve("snapshot.db"));
                case COUNTS -> q::counts;
                case PUBLISH -> () -> q.publish(msg("b"));
                case PUBLISH_EMPTY -> () -> q.publish(List.of());
                case SETTLE -> () -> q.settle(chunk.ackAll());
                case SETTLE_EMPTY -> () -> q.settle(empty.ackAll());
                case EXTEND -> () -> q.extend(chunk, Duration.ofSeconds(1L));
                case EXTEND_EMPTY -> () -> q.extend(empty, Duration.ofSeconds(1L));
                case INVALID_COUNT -> () -> q.pull(0, Duration.ZERO);
                case INVALID_WAIT -> () -> q.pull(1, Duration.ofSeconds(-1L));
                case INVALID_LEASE -> () -> q.pull(1, Duration.ZERO, Duration.ZERO);
            };
            expected = switch (operation) {
                case INVALID_COUNT, INVALID_WAIT, INVALID_LEASE -> IllegalArgumentException.class;
                default -> IllegalStateException.class;
            };
            Assertions.assertThrows(
                    expected, call, "The operation should reject the closed queue or invalid argument.");
        }
    }

    @Test
    @DisplayName("매우 긴 대기에도 메시지를 꺼낸다")
    void retrievesMessagesEvenAfterAVeryLongWait() throws Exception {
        final Queue q;
        q = this.open().declare("long-wait", QueueOptions.defaults());
        q.publish(msg("ready"));
        Assertions.assertEquals(
                "ready",
                text(q.pull(1, Duration.ofSeconds(Long.MAX_VALUE)).messages().getFirst()),
                "Text should match the expected value.");
    }

    @Test
    @DisplayName("counts는 준비 메시지 개수를 돌려준다 — before publish")
    void readyCountIsZeroBeforePublish() throws Exception {
        final Queue q;
        q = this.open().declare("q", QueueOptions.defaults());
        Assertions.assertEquals(0L, q.counts().ready(), "Ready should match the expected value.");
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        q.pull(2, Duration.ZERO);
    }

    @Test
    @DisplayName("counts는 준비 메시지 개수를 돌려준다 — after publish")
    void readyCountIncludesPublishedMessages() throws Exception {
        final Queue q;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        Assertions.assertEquals(3L, q.counts().ready(), "Ready should match the expected value.");
        q.pull(2, Duration.ZERO);
    }

    @Test
    @DisplayName("counts는 준비 메시지 개수를 돌려준다 — after pull")
    void readyCountExcludesPulledMessages() throws Exception {
        final Queue q;
        q = this.open().declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        q.pull(2, Duration.ZERO);
        Assertions.assertEquals(1L, q.counts().ready(), "Ready should match the expected value.");
    }

    @Test
    @DisplayName("큐마다 메시지가 분리된다 — other Queue Has No Ready Messages")
    void otherQueueHasNoReadyMessages() throws Exception {
        final Queue a;
        final Queue b;
        try (Smq smq = this.open()) {
            a = smq.declare("a", QueueOptions.defaults());
            b = smq.declare("b", QueueOptions.defaults());
            a.publish(msg("x"));
            Assertions.assertEquals(0L, b.counts().ready(), "Ready should match the expected value.");
        }
    }

    @Test
    @DisplayName("큐마다 메시지가 분리된다 — other Queue Does Not Deliver Published Message")
    void otherQueueDoesNotDeliverPublishedMessage() throws Exception {
        final Queue a;
        final Queue b;
        try (Smq smq = this.open()) {
            a = smq.declare("a", QueueOptions.defaults());
            b = smq.declare("b", QueueOptions.defaults());
            a.publish(msg("x"));
            Assertions.assertTrue(b.pull(1, Duration.ZERO).messages().isEmpty(), "Messages should be empty.");
        }
    }

    @Test
    @DisplayName("큐마다 메시지가 분리된다 — published Message Remains In Its Own Queue")
    void publishedMessageRemainsInItsOwnQueue() throws Exception {
        final Queue a;
        final Queue b;
        try (Smq smq = this.open()) {
            a = smq.declare("a", QueueOptions.defaults());
            b = smq.declare("b", QueueOptions.defaults());
            a.publish(msg("x"));
            b.pull(1, Duration.ZERO);
            Assertions.assertEquals(
                    1, a.pull(1, Duration.ZERO).messages().size(), "Size should match the expected value.");
        }
    }

    @Test
    @DisplayName("백년을 넘는 발행 지연은 거부한다")
    void publishDelaysExceeding100YearsAreRejected() {
        final Duration tooLong;
        tooLong = Duration.ofDays(36_500L).plusNanos(1L);
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> Assertions.assertNotNull(
                        msg("x").withDelay(tooLong), "With delay should throw IllegalArgumentException."),
                "With delay should throw IllegalArgumentException.");
    }

    private static Duration century() {
        return Duration.ofDays(36_500L);
    }

    @Test
    @DisplayName("100년보다 긴 발행 지연은 거부한다")
    void publishingDelayLongerThanCenturyIsRejected() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new OutgoingMessage(new byte[0], Map.of(), century().plusNanos(1L)),
                "A delay longer than 100 years should be rejected.");
    }

    @Test
    @DisplayName("100년보다 긴 메모리 리스는 거부한다")
    void memoryLeaseLongerThanCenturyIsRejected() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> Smq.inMemory().leaseDuration(century().plusNanos(1L)),
                "A lease longer than 100 years should be rejected.");
    }

    @Test
    @DisplayName("100년보다 긴 SQLite 리스는 거부한다")
    void sqliteLeaseLongerThanCenturyIsRejected() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> Smq.sqlite(this.dir.resolve("unused.db"))
                        .leaseDuration(century().plusNanos(1L)),
                "A lease longer than 100 years should be rejected.");
    }

    @Test
    @DisplayName("100년보다 긴 pull 리스는 거부한다")
    void pullLeaseLongerThanCenturyIsRejected() throws Exception {
        final Queue q;
        q = this.open(century()).declare("limits", QueueOptions.defaults());
        q.publish(msg("ready"));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> q.pull(1, Duration.ZERO, century().plusNanos(1L)),
                "A pull lease longer than 100 years should be rejected.");
    }

    @Test
    @DisplayName("열고 try with resources로 닫을 수 있다")
    void itCanBeOpenedAndClosedUsingTryWithResources() {
        try (Smq smq = this.open()) {
            Assertions.assertNotNull(smq, "Queue manager should be present.");
        }
    }

    private Smq declaredQueueManager() {
        final Smq smq;
        smq = this.open();
        smq.declare("orders", QueueOptions.defaults());
        return smq;
    }

    private Queue declaredQueue() {
        return this.declaredQueueManager().queue("orders");
    }

    @Test
    @DisplayName("선언한 큐는 선언한 이름을 가진다")
    void declaredQueueRetainsItsName() {
        Assertions.assertEquals("orders", this.declaredQueue().name(), "The declared queue should retain its name.");
    }

    @Test
    @DisplayName("queue 조회는 선언한 큐 이름을 반환한다")
    void queueLookupRetainsItsName() {
        Assertions.assertEquals(
                "orders",
                this.declaredQueueManager().queue("orders").name(),
                "The looked-up queue should retain its name.");
    }

    @Test
    @DisplayName("없는 queue 조회는 QueueNotFoundException이다")
    void missingQueueLookupThrows() {
        try (Smq smq = this.declaredQueueManager()) {
            Assertions.assertThrows(
                    QueueNotFoundException.class, () -> smq.queue("missing"), "A missing queue lookup should fail.");
        }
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
    void publishedPayloadIsPreserved() throws Exception {
        final Queue q;
        final byte[] payload;
        final Map<String, String> headers;
        final Message m;
        q = this.open().declare("q", QueueOptions.defaults());
        payload = new byte[] {0, 1, 2, -1, 0};
        headers = Map.of("k", "v", "한글", "값", "empty", "");
        q.publish(OutgoingMessage.of(payload).withHeaders(headers));
        m = q.pull(1, Duration.ZERO).messages().getFirst();
        Assertions.assertArrayEquals(payload, m.payload(), "Payload should match the expected value.");
    }

    @Test
    @DisplayName("payload와 헤더가 그대로 전달된다 — published Headers Are Preserved")
    void publishedHeadersArePreserved() throws Exception {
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
    @DisplayName("짝이 없는 surrogate를 헤더에 허용하지 않는다")
    void unpairedSurrogatesAreNotAllowedInTheHeader() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new OutgoingMessage(new byte[0], Map.of("?", "one", "\ud800", "two"), Duration.ZERO),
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
    void fifoOrderFollowsPublishOrderAcrossBatches() throws Exception {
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

    private static List<String> invalidQueueNames() {
        return List.of("", "has space", "a/b", "x".repeat(201));
    }

    @ParameterizedTest
    @MethodSource("invalidQueueNames")
    @DisplayName("잘못된 이름으로 큐를 선언할 수 없다")
    void invalidQueueNamesCannotBeDeclared(final String name) {
        try (Smq smq = this.open()) {
            Assertions.assertThrows(
                    IllegalArgumentException.class,
                    () -> smq.declare(name, QueueOptions.defaults()),
                    "Declaring an invalid queue name should fail.");
        }
    }

    @ParameterizedTest
    @MethodSource("invalidQueueNames")
    @DisplayName("잘못된 이름으로 큐를 조회할 수 없다")
    void invalidQueueNamesCannotBeLookedUp(final String name) {
        try (Smq smq = this.open()) {
            Assertions.assertThrows(
                    IllegalArgumentException.class,
                    () -> smq.queue(name),
                    "Looking up an invalid queue name should fail.");
        }
    }

    @ParameterizedTest
    @EnumSource(InvalidPull.class)
    @DisplayName("꺼내기의 잘못된 인자는 거부한다")
    void invalidPullArgumentsAreRejected(final InvalidPull invalid) {
        final Queue q;
        final Executable call;
        try (Smq smq = this.open()) {
            q = smq.declare("q", QueueOptions.defaults());
            call = switch (invalid) {
                case ZERO_COUNT -> () -> q.pull(0, Duration.ZERO);
                case NEGATIVE_COUNT -> () -> q.pull(-1, Duration.ZERO);
                case NEGATIVE_WAIT -> () -> q.pull(1, Duration.ofSeconds(-1L));
                case ZERO_LEASE -> () -> q.pull(1, Duration.ZERO, Duration.ZERO);
                case NEGATIVE_LEASE -> () -> smq.queue("q").pull(1, Duration.ZERO, Duration.ofSeconds(-1L));
            };
            Assertions.assertThrows(
                    IllegalArgumentException.class, call, "An invalid pull argument should be rejected.");
        }
    }

    @Test
    @DisplayName("예외 계층의 뿌리는 unchecked SmqException — unchecked root")
    void smqExceptionExtendsRuntimeException() {
        Assertions.assertTrue(
                RuntimeException.class.isAssignableFrom(SmqException.class), "Type should be assignable.");
    }

    @Test
    @DisplayName("예외 계층의 뿌리는 unchecked SmqException — queue exception")
    void queueNotFoundExceptionExtendsSmqException() {
        Assertions.assertTrue(
                SmqException.class.isAssignableFrom(QueueNotFoundException.class), "Type should be assignable.");
    }

    @Test
    @DisplayName("같은 옵션으로 여러 번 선언해도 아무 일이 없다 — redeclared Queue Retains Options")
    void redeclaredQueueRetainsOptions() throws Exception {
        final QueueOptions options;
        final Queue first;
        final Queue again;
        try (Smq smq = this.open()) {
            smq.declare("orders.dead", QueueOptions.defaults());
            options = QueueOptions.defaults().maxDeliveries(5, "orders.dead");
            first = smq.declare("orders", options);
            first.publish(msg("a"));
            again = smq.declare("orders", options);
            Assertions.assertEquals(options, again.options(), "Options should match the expected value.");
        }
    }

    @Test
    @DisplayName("같은 옵션으로 여러 번 선언해도 아무 일이 없다 — lookup After Redeclaration Retains Options")
    void lookupAfterRedeclarationRetainsOptions() throws Exception {
        final QueueOptions options;
        final Queue first;
        try (Smq smq = this.open()) {
            smq.declare("orders.dead", QueueOptions.defaults());
            options = QueueOptions.defaults().maxDeliveries(5, "orders.dead");
            first = smq.declare("orders", options);
            first.publish(msg("a"));
            smq.declare("orders", options);
            Assertions.assertEquals(options, smq.queue("orders").options(), "Options should match the expected value.");
        }
    }

    @Test
    @DisplayName("같은 옵션으로 여러 번 선언해도 아무 일이 없다 — redeclaration Preserves Messages")
    void redeclarationPreservesMessages() throws Exception {
        final QueueOptions options;
        final Queue first;
        final Queue again;
        try (Smq smq = this.open()) {
            smq.declare("orders.dead", QueueOptions.defaults());
            options = QueueOptions.defaults().maxDeliveries(5, "orders.dead");
            first = smq.declare("orders", options);
            first.publish(msg("a"));
            again = smq.declare("orders", options);
            Assertions.assertEquals(1L, again.counts().ready(), "Ready should match the expected value.");
        }
    }

    @Test
    @DisplayName("이미 있는 큐를 다른 옵션으로 선언하면 기존과 요청 옵션을 담은 QueueDeclarationConflictException — check 1")
    void
            ifAnExistingQueueIsDeclaredWithDifferentOptionsAQueueDeclarationConflictExceptionContainingTheExistingOptionsAndTheRequestedOptionsWillBeThrown() {
        final QueueOptions existing;
        final QueueOptions requested;
        final QueueDeclarationConflictException e;
        try (Smq smq = this.open()) {
            smq.declare("dead", QueueOptions.defaults());
            existing = QueueOptions.defaults().maxDeliveries(3, "dead");
            requested = QueueOptions.defaults().maxDeliveries(5, "dead");
            smq.declare("orders", existing);
            final var assertionValue6 = captureThrowable(() -> smq.declare("orders", requested));
            Assertions.assertInstanceOf(
                    QueueDeclarationConflictException.class,
                    assertionValue6,
                    "Declare should throw QueueDeclarationConflictException.");
            e = (QueueDeclarationConflictException) (QueueDeclarationConflictException) assertionValue6;
            final var assertionValue4Argument2 = e.queue();
            evaluatePmdArgument(assertionValue4Argument2);
            final var assertionValue3Argument2 = e.existing();
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument2 = e.requested();
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1Argument2 = smq.queue("orders").options();
            evaluatePmdArgument(assertionValue1Argument2);
        }
    }

    @Test
    @DisplayName("이미 있는 큐를 다른 옵션으로 선언하면 기존과 요청 옵션을 담은 QueueDeclarationConflictException — check 2")
    void
            ifAnExistingQueueIsDeclaredWithDifferentOptionsAQueueDeclarationConflictExceptionContainingTheExistingOptionsAndTheRequestedOptionsWillBeThrownCheck2() {
        final QueueOptions existing;
        final QueueOptions requested;
        final QueueDeclarationConflictException e;
        try (Smq smq = this.open()) {
            smq.declare("dead", QueueOptions.defaults());
            existing = QueueOptions.defaults().maxDeliveries(3, "dead");
            requested = QueueOptions.defaults().maxDeliveries(5, "dead");
            smq.declare("orders", existing);
            final var assertionValue6 = captureThrowable(() -> smq.declare("orders", requested));
            e = (QueueDeclarationConflictException) (QueueDeclarationConflictException) assertionValue6;
            Assertions.assertInstanceOf(SmqException.class, e, "Value should be an instance of SmqException.");
            final var assertionValue4Argument2 = e.queue();
            evaluatePmdArgument(assertionValue4Argument2);
            final var assertionValue3Argument2 = e.existing();
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument2 = e.requested();
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1Argument2 = smq.queue("orders").options();
            evaluatePmdArgument(assertionValue1Argument2);
        }
    }

    @Test
    @DisplayName("이미 있는 큐를 다른 옵션으로 선언하면 기존과 요청 옵션을 담은 QueueDeclarationConflictException — check 3")
    void
            ifAnExistingQueueIsDeclaredWithDifferentOptionsAQueueDeclarationConflictExceptionContainingTheExistingOptionsAndTheRequestedOptionsWillBeThrownCheck3() {
        final QueueOptions existing;
        final QueueOptions requested;
        final QueueDeclarationConflictException e;
        try (Smq smq = this.open()) {
            smq.declare("dead", QueueOptions.defaults());
            existing = QueueOptions.defaults().maxDeliveries(3, "dead");
            requested = QueueOptions.defaults().maxDeliveries(5, "dead");
            smq.declare("orders", existing);
            final var assertionValue6 = captureThrowable(() -> smq.declare("orders", requested));
            e = (QueueDeclarationConflictException) (QueueDeclarationConflictException) assertionValue6;
            final var assertionValue4Argument2 = e.queue();
            Assertions.assertEquals("orders", assertionValue4Argument2, "Queue should match the expected value.");
            final var assertionValue3Argument2 = e.existing();
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument2 = e.requested();
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1Argument2 = smq.queue("orders").options();
            evaluatePmdArgument(assertionValue1Argument2);
        }
    }

    @Test
    @DisplayName("이미 있는 큐를 다른 옵션으로 선언하면 기존과 요청 옵션을 담은 QueueDeclarationConflictException — check 4")
    void
            ifAnExistingQueueIsDeclaredWithDifferentOptionsAQueueDeclarationConflictExceptionContainingTheExistingOptionsAndTheRequestedOptionsWillBeThrownCheck4() {
        final QueueOptions existing;
        final QueueOptions requested;
        final QueueDeclarationConflictException e;
        try (Smq smq = this.open()) {
            smq.declare("dead", QueueOptions.defaults());
            existing = QueueOptions.defaults().maxDeliveries(3, "dead");
            requested = QueueOptions.defaults().maxDeliveries(5, "dead");
            smq.declare("orders", existing);
            final var assertionValue6 = captureThrowable(() -> smq.declare("orders", requested));
            e = (QueueDeclarationConflictException) (QueueDeclarationConflictException) assertionValue6;
            final var assertionValue4Argument2 = e.queue();
            evaluatePmdArgument(assertionValue4Argument2);
            final var assertionValue3Argument2 = e.existing();
            Assertions.assertEquals(existing, assertionValue3Argument2, "Existing should match the expected value.");
            final var assertionValue2Argument2 = e.requested();
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1Argument2 = smq.queue("orders").options();
            evaluatePmdArgument(assertionValue1Argument2);
        }
    }

    @Test
    @DisplayName("이미 있는 큐를 다른 옵션으로 선언하면 기존과 요청 옵션을 담은 QueueDeclarationConflictException — check 5")
    void
            ifAnExistingQueueIsDeclaredWithDifferentOptionsAQueueDeclarationConflictExceptionContainingTheExistingOptionsAndTheRequestedOptionsWillBeThrownCheck5() {
        final QueueOptions existing;
        final QueueOptions requested;
        final QueueDeclarationConflictException e;
        try (Smq smq = this.open()) {
            smq.declare("dead", QueueOptions.defaults());
            existing = QueueOptions.defaults().maxDeliveries(3, "dead");
            requested = QueueOptions.defaults().maxDeliveries(5, "dead");
            smq.declare("orders", existing);
            final var assertionValue6 = captureThrowable(() -> smq.declare("orders", requested));
            e = (QueueDeclarationConflictException) (QueueDeclarationConflictException) assertionValue6;
            final var assertionValue4Argument2 = e.queue();
            evaluatePmdArgument(assertionValue4Argument2);
            final var assertionValue3Argument2 = e.existing();
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument2 = e.requested();
            Assertions.assertEquals(requested, assertionValue2Argument2, "Requested should match the expected value.");
            final var assertionValue1Argument2 = smq.queue("orders").options();
            evaluatePmdArgument(assertionValue1Argument2);
        }
    }

    @Test
    @DisplayName("이미 있는 큐를 다른 옵션으로 선언하면 기존과 요청 옵션을 담은 QueueDeclarationConflictException — check 6")
    void
            ifAnExistingQueueIsDeclaredWithDifferentOptionsAQueueDeclarationConflictExceptionContainingTheExistingOptionsAndTheRequestedOptionsWillBeThrownCheck6() {
        final QueueOptions existing;
        final QueueOptions requested;
        final QueueDeclarationConflictException e;
        try (Smq smq = this.open()) {
            smq.declare("dead", QueueOptions.defaults());
            existing = QueueOptions.defaults().maxDeliveries(3, "dead");
            requested = QueueOptions.defaults().maxDeliveries(5, "dead");
            smq.declare("orders", existing);
            final var assertionValue6 = captureThrowable(() -> smq.declare("orders", requested));
            e = (QueueDeclarationConflictException) (QueueDeclarationConflictException) assertionValue6;
            final var assertionValue4Argument2 = e.queue();
            evaluatePmdArgument(assertionValue4Argument2);
            final var assertionValue3Argument2 = e.existing();
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument2 = e.requested();
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1Argument2 = smq.queue("orders").options();
            Assertions.assertEquals(existing, assertionValue1Argument2, "Options should match the expected value.");
        }
    }

    @Test
    @DisplayName("dead letter 큐 없이 최대 전달 횟수를 지정할 수 없다")
    void maxDeliveriesRequiresDeadLetterQueue() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new QueueOptions(OptionalInt.of(3), Optional.empty(), false),
                "A delivery limit should require a dead letter queue.");
    }

    @Test
    @DisplayName("최대 전달 횟수는 양수여야 한다")
    void maxDeliveriesMustBePositive() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> Assertions.assertNotNull(
                        QueueOptions.defaults().maxDeliveries(0, "dead"), "The delivery limit should be positive."),
                "The delivery limit should be positive.");
    }

    @Test
    @DisplayName("기본 최대 전달 횟수는 무제한이다")
    void defaultMaxDeliveriesIsUnlimited() {
        Assertions.assertTrue(
                QueueOptions.defaults().maxDeliveries().isEmpty(), "The default delivery limit should be absent.");
    }

    @Test
    @DisplayName("dead letter 큐를 지정해도 최대 전달 횟수는 기본적으로 무제한이다")
    void deadLetterQueueDoesNotSetDeliveryLimit() {
        Assertions.assertTrue(
                QueueOptions.defaults().deadLetterQueue("dead").maxDeliveries().isEmpty(),
                "A dead letter queue should not set a delivery limit.");
    }

    @Test
    @DisplayName("최대 전달 횟수를 지정하지 않은 큐는 무제한이다")
    void declaredDeadLetterQueueHasUnlimitedDeliveriesByDefault() {
        final Queue q;
        try (Smq smq = this.open()) {
            smq.declare("dead", QueueOptions.defaults());
            q = smq.declare("orders", QueueOptions.defaults().deadLetterQueue("dead"));
            Assertions.assertTrue(
                    q.options().maxDeliveries().isEmpty(), "The declared queue should have no delivery limit.");
        }
    }

    @Test
    @DisplayName("최대 전달 횟수를 지정하지 않아도 dead letter 큐는 저장된다")
    void declaredQueueRetainsDeadLetterWithoutDeliveryLimit() {
        try (Smq smq = this.open()) {
            smq.declare("dead", QueueOptions.defaults());
            smq.declare("orders", QueueOptions.defaults().deadLetterQueue("dead"));
            Assertions.assertEquals(
                    Optional.of("dead"),
                    smq.queue("orders").options().deadLetterQueue(),
                    "The declared queue should retain its dead letter queue.");
        }
    }

    @Test
    @DisplayName("자기 자신을 dead letter 큐로 지정하면 오류이고 없는 큐를 지정하면 선언 오류다 — check 1")
    void
            designatingYourselfAsADeadLetterQueueResultsInAnErrorAndDesignatingANonExistentQueueResultsInADeclarationError() {
        final QueueNotFoundException e;
        try (Smq smq = this.open()) {
            final var assertionValue5 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders")));
            Assertions.assertInstanceOf(
                    IllegalArgumentException.class, assertionValue5, "Declare should throw IllegalArgumentException.");
            final var assertionValue4 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "orders")));
            evaluatePmdArgument(assertionValue4);
            final var assertionValue3 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "missing")));
            e = (QueueNotFoundException) (QueueNotFoundException) assertionValue3;
            final var assertionValue2Argument2 = e.queue();
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1 = captureThrowable(() -> smq.queue("orders"));
            evaluatePmdArgument(assertionValue1);
        }
    }

    @Test
    @DisplayName("자기 자신을 dead letter 큐로 지정하면 오류이고 없는 큐를 지정하면 선언 오류다 — check 2")
    void
            designatingYourselfAsADeadLetterQueueResultsInAnErrorAndDesignatingANonExistentQueueResultsInADeclarationErrorCheck2() {
        final QueueNotFoundException e;
        try (Smq smq = this.open()) {
            final var assertionValue5 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders")));
            evaluatePmdArgument(assertionValue5);
            final var assertionValue4 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "orders")));
            Assertions.assertInstanceOf(
                    IllegalArgumentException.class, assertionValue4, "Declare should throw IllegalArgumentException.");
            final var assertionValue3 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "missing")));
            e = (QueueNotFoundException) (QueueNotFoundException) assertionValue3;
            final var assertionValue2Argument2 = e.queue();
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1 = captureThrowable(() -> smq.queue("orders"));
            evaluatePmdArgument(assertionValue1);
        }
    }

    @Test
    @DisplayName("자기 자신을 dead letter 큐로 지정하면 오류이고 없는 큐를 지정하면 선언 오류다 — check 3")
    void
            designatingYourselfAsADeadLetterQueueResultsInAnErrorAndDesignatingANonExistentQueueResultsInADeclarationErrorCheck3() {
        final QueueNotFoundException e;
        try (Smq smq = this.open()) {
            final var assertionValue5 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders")));
            evaluatePmdArgument(assertionValue5);
            final var assertionValue4 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "orders")));
            evaluatePmdArgument(assertionValue4);
            final var assertionValue3 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "missing")));
            Assertions.assertInstanceOf(
                    QueueNotFoundException.class, assertionValue3, "Declare should throw QueueNotFoundException.");
            e = (QueueNotFoundException) (QueueNotFoundException) assertionValue3;
            final var assertionValue2Argument2 = e.queue();
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1 = captureThrowable(() -> smq.queue("orders"));
            evaluatePmdArgument(assertionValue1);
        }
    }

    @Test
    @DisplayName("자기 자신을 dead letter 큐로 지정하면 오류이고 없는 큐를 지정하면 선언 오류다 — check 4")
    void
            designatingYourselfAsADeadLetterQueueResultsInAnErrorAndDesignatingANonExistentQueueResultsInADeclarationErrorCheck4() {
        final QueueNotFoundException e;
        try (Smq smq = this.open()) {
            final var assertionValue5 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders")));
            evaluatePmdArgument(assertionValue5);
            final var assertionValue4 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "orders")));
            evaluatePmdArgument(assertionValue4);
            final var assertionValue3 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "missing")));
            e = (QueueNotFoundException) (QueueNotFoundException) assertionValue3;
            final var assertionValue2Argument2 = e.queue();
            Assertions.assertEquals("missing", assertionValue2Argument2, "Queue should match the expected value.");
            final var assertionValue1 = captureThrowable(() -> smq.queue("orders"));
            evaluatePmdArgument(assertionValue1);
        }
    }

    @Test
    @DisplayName("자기 자신을 dead letter 큐로 지정하면 오류이고 없는 큐를 지정하면 선언 오류다 — check 5")
    void
            designatingYourselfAsADeadLetterQueueResultsInAnErrorAndDesignatingANonExistentQueueResultsInADeclarationErrorCheck5() {
        final QueueNotFoundException e;
        try (Smq smq = this.open()) {
            final var assertionValue5 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders")));
            evaluatePmdArgument(assertionValue5);
            final var assertionValue4 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "orders")));
            evaluatePmdArgument(assertionValue4);
            final var assertionValue3 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "missing")));
            e = (QueueNotFoundException) (QueueNotFoundException) assertionValue3;
            final var assertionValue2Argument2 = e.queue();
            evaluatePmdArgument(assertionValue2Argument2);
            final var assertionValue1 = captureThrowable(() -> smq.queue("orders"));
            Assertions.assertInstanceOf(
                    QueueNotFoundException.class, assertionValue1, "Queue should throw QueueNotFoundException.");
        }
    }

    @Test
    @DisplayName("singleActiveConsumer가 저장되어 options와 재선언 비교에 반영된다 — check 1")
    void singleactiveconsumerIsStoredAndReflectedInTheComparisonBetweenOptionsAndReDeclarations() {
        final QueueOptions single;
        final Queue q;
        final QueueDeclarationConflictException e;
        try (Smq smq = this.open()) {
            single = QueueOptions.defaults().singleActiveConsumer(true);
            q = smq.declare("ordered", single);
            final var assertionValue7Argument1 = q.options().singleActiveConsumer();
            Assertions.assertTrue(assertionValue7Argument1, "Single active consumer mode should be enabled.");
            final var assertionValue6Argument1 = smq.queue("ordered").options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue6Argument1);
            final var assertionValue5Argument2 = smq.declare("ordered", single).options();
            evaluatePmdArgument(assertionValue5Argument2);
            final var assertionValue4 = captureThrowable(() -> smq.declare("ordered", QueueOptions.defaults()));
            e = (QueueDeclarationConflictException) (QueueDeclarationConflictException) assertionValue4;
            final var assertionValue3Argument2 = e.existing();
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument1 =
                    smq.declare("plain", QueueOptions.defaults()).options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue1 = captureThrowable(() -> smq.declare("plain", single));
            evaluatePmdArgument(assertionValue1);
        }
    }

    @Test
    @DisplayName("singleActiveConsumer가 저장되어 options와 재선언 비교에 반영된다 — check 2")
    void singleactiveconsumerIsStoredAndReflectedInTheComparisonBetweenOptionsAndReDeclarationsCheck2() {
        final QueueOptions single;
        final Queue q;
        final QueueDeclarationConflictException e;
        try (Smq smq = this.open()) {
            single = QueueOptions.defaults().singleActiveConsumer(true);
            q = smq.declare("ordered", single);
            final var assertionValue7Argument1 = q.options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue7Argument1);
            final var assertionValue6Argument1 = smq.queue("ordered").options().singleActiveConsumer();
            Assertions.assertTrue(assertionValue6Argument1, "Single active consumer mode should be enabled.");
            final var assertionValue5Argument2 = smq.declare("ordered", single).options();
            evaluatePmdArgument(assertionValue5Argument2);
            final var assertionValue4 = captureThrowable(() -> smq.declare("ordered", QueueOptions.defaults()));
            e = (QueueDeclarationConflictException) (QueueDeclarationConflictException) assertionValue4;
            final var assertionValue3Argument2 = e.existing();
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument1 =
                    smq.declare("plain", QueueOptions.defaults()).options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue1 = captureThrowable(() -> smq.declare("plain", single));
            evaluatePmdArgument(assertionValue1);
        }
    }

    @Test
    @DisplayName("singleActiveConsumer가 저장되어 options와 재선언 비교에 반영된다 — check 3")
    void singleactiveconsumerIsStoredAndReflectedInTheComparisonBetweenOptionsAndReDeclarationsCheck3() {
        final QueueOptions single;
        final Queue q;
        final QueueDeclarationConflictException e;
        try (Smq smq = this.open()) {
            single = QueueOptions.defaults().singleActiveConsumer(true);
            q = smq.declare("ordered", single);
            final var assertionValue7Argument1 = q.options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue7Argument1);
            final var assertionValue6Argument1 = smq.queue("ordered").options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue6Argument1);
            final var assertionValue5Argument2 = smq.declare("ordered", single).options();
            Assertions.assertEquals(single, assertionValue5Argument2, "Options should match the expected value.");
            final var assertionValue4 = captureThrowable(() -> smq.declare("ordered", QueueOptions.defaults()));
            e = (QueueDeclarationConflictException) (QueueDeclarationConflictException) assertionValue4;
            final var assertionValue3Argument2 = e.existing();
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument1 =
                    smq.declare("plain", QueueOptions.defaults()).options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue1 = captureThrowable(() -> smq.declare("plain", single));
            evaluatePmdArgument(assertionValue1);
        }
    }

    @Test
    @DisplayName("singleActiveConsumer가 저장되어 options와 재선언 비교에 반영된다 — check 4")
    void singleactiveconsumerIsStoredAndReflectedInTheComparisonBetweenOptionsAndReDeclarationsCheck4() {
        final QueueOptions single;
        final Queue q;
        final QueueDeclarationConflictException e;
        try (Smq smq = this.open()) {
            single = QueueOptions.defaults().singleActiveConsumer(true);
            q = smq.declare("ordered", single);
            final var assertionValue7Argument1 = q.options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue7Argument1);
            final var assertionValue6Argument1 = smq.queue("ordered").options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue6Argument1);
            final var assertionValue5Argument2 = smq.declare("ordered", single).options();
            evaluatePmdArgument(assertionValue5Argument2);
            final var assertionValue4 = captureThrowable(() -> smq.declare("ordered", QueueOptions.defaults()));
            Assertions.assertInstanceOf(
                    QueueDeclarationConflictException.class,
                    assertionValue4,
                    "Declare should throw QueueDeclarationConflictException.");
            e = (QueueDeclarationConflictException) (QueueDeclarationConflictException) assertionValue4;
            final var assertionValue3Argument2 = e.existing();
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument1 =
                    smq.declare("plain", QueueOptions.defaults()).options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue1 = captureThrowable(() -> smq.declare("plain", single));
            evaluatePmdArgument(assertionValue1);
        }
    }

    @Test
    @DisplayName("singleActiveConsumer가 저장되어 options와 재선언 비교에 반영된다 — check 5")
    void singleactiveconsumerIsStoredAndReflectedInTheComparisonBetweenOptionsAndReDeclarationsCheck5() {
        final QueueOptions single;
        final Queue q;
        final QueueDeclarationConflictException e;
        try (Smq smq = this.open()) {
            single = QueueOptions.defaults().singleActiveConsumer(true);
            q = smq.declare("ordered", single);
            final var assertionValue7Argument1 = q.options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue7Argument1);
            final var assertionValue6Argument1 = smq.queue("ordered").options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue6Argument1);
            final var assertionValue5Argument2 = smq.declare("ordered", single).options();
            evaluatePmdArgument(assertionValue5Argument2);
            final var assertionValue4 = captureThrowable(() -> smq.declare("ordered", QueueOptions.defaults()));
            e = (QueueDeclarationConflictException) (QueueDeclarationConflictException) assertionValue4;
            final var assertionValue3Argument2 = e.existing();
            Assertions.assertEquals(single, assertionValue3Argument2, "Existing should match the expected value.");
            final var assertionValue2Argument1 =
                    smq.declare("plain", QueueOptions.defaults()).options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue1 = captureThrowable(() -> smq.declare("plain", single));
            evaluatePmdArgument(assertionValue1);
        }
    }

    @Test
    @DisplayName("singleActiveConsumer가 저장되어 options와 재선언 비교에 반영된다 — check 6")
    void singleactiveconsumerIsStoredAndReflectedInTheComparisonBetweenOptionsAndReDeclarationsCheck6() {
        final QueueOptions single;
        final Queue q;
        final QueueDeclarationConflictException e;
        try (Smq smq = this.open()) {
            single = QueueOptions.defaults().singleActiveConsumer(true);
            q = smq.declare("ordered", single);
            final var assertionValue7Argument1 = q.options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue7Argument1);
            final var assertionValue6Argument1 = smq.queue("ordered").options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue6Argument1);
            final var assertionValue5Argument2 = smq.declare("ordered", single).options();
            evaluatePmdArgument(assertionValue5Argument2);
            final var assertionValue4 = captureThrowable(() -> smq.declare("ordered", QueueOptions.defaults()));
            e = (QueueDeclarationConflictException) (QueueDeclarationConflictException) assertionValue4;
            final var assertionValue3Argument2 = e.existing();
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument1 =
                    smq.declare("plain", QueueOptions.defaults()).options().singleActiveConsumer();
            Assertions.assertFalse(assertionValue2Argument1, "Single active consumer mode should be disabled.");
            final var assertionValue1 = captureThrowable(() -> smq.declare("plain", single));
            evaluatePmdArgument(assertionValue1);
        }
    }

    @Test
    @DisplayName("singleActiveConsumer가 저장되어 options와 재선언 비교에 반영된다 — check 7")
    void singleactiveconsumerIsStoredAndReflectedInTheComparisonBetweenOptionsAndReDeclarationsCheck7() {
        final QueueOptions single;
        final Queue q;
        final QueueDeclarationConflictException e;
        try (Smq smq = this.open()) {
            single = QueueOptions.defaults().singleActiveConsumer(true);
            q = smq.declare("ordered", single);
            final var assertionValue7Argument1 = q.options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue7Argument1);
            final var assertionValue6Argument1 = smq.queue("ordered").options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue6Argument1);
            final var assertionValue5Argument2 = smq.declare("ordered", single).options();
            evaluatePmdArgument(assertionValue5Argument2);
            final var assertionValue4 = captureThrowable(() -> smq.declare("ordered", QueueOptions.defaults()));
            e = (QueueDeclarationConflictException) (QueueDeclarationConflictException) assertionValue4;
            final var assertionValue3Argument2 = e.existing();
            evaluatePmdArgument(assertionValue3Argument2);
            final var assertionValue2Argument1 =
                    smq.declare("plain", QueueOptions.defaults()).options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue2Argument1);
            final var assertionValue1 = captureThrowable(() -> smq.declare("plain", single));
            Assertions.assertInstanceOf(
                    QueueDeclarationConflictException.class,
                    assertionValue1,
                    "Declare should throw QueueDeclarationConflictException.");
        }
    }

    private Smq queueWithMessagesForDeletion() {
        final Smq smq;
        smq = this.open();
        smq.declare("orders", QueueOptions.defaults()).publish(List.of(msg("a"), msg("b")));
        return smq;
    }

    @Test
    @DisplayName("기존 큐 삭제는 true를 반환한다")
    void deletingExistingQueueReturnsTrue() {
        Assertions.assertTrue(
                this.queueWithMessagesForDeletion().delete("orders"), "An existing queue should be deleted.");
    }

    @Test
    @DisplayName("같은 큐를 두 번째 삭제하면 false를 반환한다")
    void deletingQueueAgainReturnsFalse() {
        try (Smq smq = this.queueWithMessagesForDeletion()) {
            smq.delete("orders");
            Assertions.assertFalse(smq.delete("orders"), "An absent queue should not be deleted.");
        }
    }

    @Test
    @DisplayName("선언하지 않은 큐 삭제는 false를 반환한다")
    void deletingNeverDeclaredQueueReturnsFalse() {
        Assertions.assertFalse(
                this.queueWithMessagesForDeletion().delete("never-declared"),
                "A never-declared queue should not be deleted.");
    }

    @Test
    @DisplayName("삭제한 큐를 조회하면 QueueNotFoundException이다")
    void deletedQueueCannotBeLookedUp() {
        try (Smq smq = this.queueWithMessagesForDeletion()) {
            smq.delete("orders");
            Assertions.assertThrows(
                    QueueNotFoundException.class, () -> smq.queue("orders"), "A deleted queue should not be found.");
        }
    }

    @Test
    @DisplayName("잘못된 큐 이름 삭제는 거부한다")
    void deletingInvalidQueueNameIsRejected() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> this.queueWithMessagesForDeletion().delete("bad name"),
                "An invalid queue name should be rejected.");
    }

    @Test
    @DisplayName("삭제한 큐를 다시 선언하면 메시지가 비어 있다")
    void redeclaredQueueStartsEmptyAfterDeletion() {
        try (Smq smq = this.queueWithMessagesForDeletion()) {
            smq.delete("orders");
            Assertions.assertEquals(
                    0L,
                    smq.declare("orders", QueueOptions.defaults()).counts().ready(),
                    "A redeclared queue should start empty.");
        }
    }

    private Smq deadLetterReferenceScenario() {
        final Smq smq;
        smq = this.open();
        smq.declare("dead", QueueOptions.defaults());
        smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "dead"));
        return smq;
    }

    private QueueInUseException deleteReferencedDeadQueue(final Smq smq) {
        try {
            smq.delete("dead");
        } catch (QueueInUseException e) {
            return e;
        }
        throw new AssertionError("A referenced dead letter queue should not be deleted.");
    }

    @Test
    @DisplayName("참조 중인 dead letter 큐 삭제는 거부한다")
    void referencedDeadLetterQueueCannotBeDeleted() {
        try (Smq smq = this.deadLetterReferenceScenario()) {
            Assertions.assertThrows(
                    QueueInUseException.class,
                    () -> smq.delete("dead"),
                    "A referenced dead letter queue should not be deleted.");
        }
    }

    @Test
    @DisplayName("QueueInUseException은 SmqException이다")
    void queueInUseExceptionExtendsSmqException() {
        Assertions.assertInstanceOf(
                SmqException.class,
                this.deleteReferencedDeadQueue(this.deadLetterReferenceScenario()),
                "QueueInUseException should be an SmqException.");
    }

    @Test
    @DisplayName("QueueInUseException은 참조된 큐 이름을 담는다")
    void queueInUseExceptionNamesReferencedQueue() {
        Assertions.assertEquals(
                "dead",
                this.deleteReferencedDeadQueue(this.deadLetterReferenceScenario())
                        .queue(),
                "The exception should identify the referenced queue.");
    }

    @Test
    @DisplayName("QueueInUseException은 참조하는 큐 이름을 담는다")
    void queueInUseExceptionNamesReferencingQueue() {
        Assertions.assertEquals(
                "orders",
                this.deleteReferencedDeadQueue(this.deadLetterReferenceScenario())
                        .referencedBy(),
                "The exception should identify the referencing queue.");
    }

    @Test
    @DisplayName("참조된 dead letter 큐는 삭제 거부 뒤에도 존재한다")
    void referencedDeadLetterQueueRemainsAfterRejectedDeletion() {
        try (Smq smq = this.deadLetterReferenceScenario()) {
            this.deleteReferencedDeadQueue(smq);
            Assertions.assertEquals("dead", smq.queue("dead").name(), "The referenced queue should remain.");
        }
    }

    @Test
    @DisplayName("참조 큐를 지운 뒤 dead letter 큐도 삭제할 수 있다")
    void deadLetterQueueCanBeDeletedAfterRemovingReference() {
        try (Smq smq = this.deadLetterReferenceScenario()) {
            smq.delete("orders");
            Assertions.assertTrue(smq.delete("dead"), "The unreferenced queue should be deleted.");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"b", "c"})
    @DisplayName("dead letter 큐 연쇄에서 참조 중인 큐는 지울 수 없다")
    void referencedDeadLetterQueueCannotBeDeleted(final String name) {
        try (Smq smq = this.open()) {
            smq.declare("c", QueueOptions.defaults());
            smq.declare("b", QueueOptions.defaults().deadLetterQueue("c"));
            smq.declare("a", QueueOptions.defaults().deadLetterQueue("b"));
            Assertions.assertThrows(
                    QueueInUseException.class, () -> smq.delete(name), "A referenced queue should not be deleted.");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"a", "b", "c"})
    @DisplayName("dead letter 큐 연쇄에서 참조를 제거한 큐는 지울 수 있다")
    void unreferencedDeadLetterQueueCanBeDeleted(final String name) {
        try (Smq smq = this.open()) {
            smq.declare("c", QueueOptions.defaults());
            smq.declare("b", QueueOptions.defaults().deadLetterQueue("c"));
            smq.declare("a", QueueOptions.defaults().deadLetterQueue("b"));
            if (!name.equals("a")) {
                smq.delete("a");
            }
            if (name.equals("c")) {
                smq.delete("b");
            }
            Assertions.assertTrue(smq.delete(name), "An unreferenced queue should be deleted.");
        }
    }

    @Test
    @DisplayName("삭제한 큐의 핸들로 발행하거나 꺼내면 QueueNotFoundException — deleted Queue Rejects Publish")
    void deletedQueueRejectsPublish() {
        final Queue q;
        try (Smq smq = this.open()) {
            q = smq.declare("orders", QueueOptions.defaults());
            smq.delete("orders");
            Assertions.assertThrows(
                    QueueNotFoundException.class,
                    () -> q.publish(msg("a")),
                    "Publish should throw QueueNotFoundException.");
        }
    }

    @Test
    @DisplayName("삭제한 큐의 핸들로 발행하거나 꺼내면 QueueNotFoundException — deleted Queue Rejects Pull")
    void deletedQueueRejectsPull() {
        final Queue q;
        try (Smq smq = this.open()) {
            q = smq.declare("orders", QueueOptions.defaults());
            smq.delete("orders");
            Assertions.assertThrows(
                    QueueNotFoundException.class,
                    () -> q.pull(1, Duration.ZERO),
                    "Pull should throw QueueNotFoundException.");
        }
    }

    @Test
    @DisplayName("삭제한 큐의 핸들로 발행하거나 꺼내면 QueueNotFoundException — deleted Queue Rejects Counts")
    void deletedQueueRejectsCounts() {
        final Queue q;
        try (Smq smq = this.open()) {
            q = smq.declare("orders", QueueOptions.defaults());
            smq.delete("orders");
            Assertions.assertThrows(
                    QueueNotFoundException.class, q::counts, "Counts should throw QueueNotFoundException.");
        }
    }

    @Test
    @DisplayName("삭제한 큐의 리스로 들어온 정산은 STALE이고 같은 이름으로 다시 선언한 큐는 새 큐다 — check 1")
    void aSettlementThatComesInAsALeaseOfADeletedQueueIsSTALEAndAQueueRedeclaredWithTheSameNameIsANewQueueCheck1()
            throws Exception {
        final Queue old;
        final Chunk oldChunk;
        final int assertionValue1Argument2;
        final Queue fresh;
        final Chunk freshChunk;
        try (Smq smq = this.open()) {
            old = smq.declare("orders", QueueOptions.defaults());
            old.publish(List.of(msg("old-1"), msg("old-2")));
            oldChunk = old.pull(10, Duration.ZERO);
            assertionValue1Argument2 = oldChunk.messages().size();
            Assertions.assertEquals(2, assertionValue1Argument2, "Size should match the expected value.");
            smq.delete("orders");
            evaluate(old.settle(oldChunk.ackAll()));
            fresh = smq.declare("orders", QueueOptions.defaults());
            evaluate(new QueueCounts(0L, 0L, 0L));
            fresh.publish(msg("new-1"));
            freshChunk = fresh.pull(10, Duration.ZERO);
            evaluate(fresh.settle(oldChunk.ackAll()));
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(fresh.settle(freshChunk.ackAll())
                    .byMessage()
                    .get(freshChunk.messages().getFirst().id()));
        }
    }

    @Test
    @DisplayName("삭제한 큐의 리스로 들어온 정산은 STALE이고 같은 이름으로 다시 선언한 큐는 새 큐다 — check 2")
    void aSettlementThatComesInAsALeaseOfADeletedQueueIsSTALEAndAQueueRedeclaredWithTheSameNameIsANewQueueCheck2()
            throws Exception {
        final Queue old;
        final Chunk oldChunk;
        final Outcomes afterDelete;
        final Queue fresh;
        final Chunk freshChunk;
        try (Smq smq = this.open()) {
            old = smq.declare("orders", QueueOptions.defaults());
            old.publish(List.of(msg("old-1"), msg("old-2")));
            oldChunk = old.pull(10, Duration.ZERO);
            smq.delete("orders");
            afterDelete = old.settle(oldChunk.ackAll());
            for (final Message m : oldChunk.messages()) {
                final Outcome assertionValue2Argument2;
                assertionValue2Argument2 = afterDelete.byMessage().get(m.id());
                Assertions.assertEquals(
                        Outcome.STALE, assertionValue2Argument2, "By message should match the expected value.");
            }
            fresh = smq.declare("orders", QueueOptions.defaults());
            evaluate(new QueueCounts(0L, 0L, 0L));
            fresh.publish(msg("new-1"));
            freshChunk = fresh.pull(10, Duration.ZERO);
            evaluate(fresh.settle(oldChunk.ackAll()));
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(fresh.settle(freshChunk.ackAll())
                    .byMessage()
                    .get(freshChunk.messages().getFirst().id()));
        }
    }

    @Test
    @DisplayName("삭제한 큐의 리스로 들어온 정산은 STALE이고 같은 이름으로 다시 선언한 큐는 새 큐다 — check 3")
    void aSettlementThatComesInAsALeaseOfADeletedQueueIsSTALEAndAQueueRedeclaredWithTheSameNameIsANewQueueCheck3()
            throws Exception {
        final Queue old;
        final Chunk oldChunk;
        final Queue fresh;
        final QueueCounts assertionValue3Argument1;
        final QueueCounts assertionValue3Argument2;
        final Chunk freshChunk;
        try (Smq smq = this.open()) {
            old = smq.declare("orders", QueueOptions.defaults());
            old.publish(List.of(msg("old-1"), msg("old-2")));
            oldChunk = old.pull(10, Duration.ZERO);
            smq.delete("orders");
            evaluate(old.settle(oldChunk.ackAll()));
            fresh = smq.declare("orders", QueueOptions.defaults());
            assertionValue3Argument1 = new QueueCounts(0L, 0L, 0L);
            assertionValue3Argument2 = fresh.counts();
            Assertions.assertEquals(
                    assertionValue3Argument1, assertionValue3Argument2, "Counts should match the expected value.");
            fresh.publish(msg("new-1"));
            freshChunk = fresh.pull(10, Duration.ZERO);
            evaluate(fresh.settle(oldChunk.ackAll()));
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(fresh.settle(freshChunk.ackAll())
                    .byMessage()
                    .get(freshChunk.messages().getFirst().id()));
        }
    }

    @Test
    @DisplayName("삭제한 큐의 리스로 들어온 정산은 STALE이고 같은 이름으로 다시 선언한 큐는 새 큐다 — check 4")
    void aSettlementThatComesInAsALeaseOfADeletedQueueIsSTALEAndAQueueRedeclaredWithTheSameNameIsANewQueueCheck4()
            throws Exception {
        final Queue old;
        final Chunk oldChunk;
        final Queue fresh;
        final Chunk freshChunk;
        final String assertionValue4Argument2;
        try (Smq smq = this.open()) {
            old = smq.declare("orders", QueueOptions.defaults());
            old.publish(List.of(msg("old-1"), msg("old-2")));
            oldChunk = old.pull(10, Duration.ZERO);
            smq.delete("orders");
            evaluate(old.settle(oldChunk.ackAll()));
            fresh = smq.declare("orders", QueueOptions.defaults());
            evaluate(new QueueCounts(0L, 0L, 0L));
            fresh.publish(msg("new-1"));
            freshChunk = fresh.pull(10, Duration.ZERO);
            assertionValue4Argument2 = text(freshChunk.messages().getFirst());
            Assertions.assertEquals("new-1", assertionValue4Argument2, "Text should match the expected value.");
            evaluate(fresh.settle(oldChunk.ackAll()));
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(fresh.settle(freshChunk.ackAll())
                    .byMessage()
                    .get(freshChunk.messages().getFirst().id()));
        }
    }

    @Test
    @DisplayName("삭제한 큐의 리스로 들어온 정산은 STALE이고 같은 이름으로 다시 선언한 큐는 새 큐다 — check 5")
    void aSettlementThatComesInAsALeaseOfADeletedQueueIsSTALEAndAQueueRedeclaredWithTheSameNameIsANewQueueCheck5()
            throws Exception {
        final Queue old;
        final Chunk oldChunk;
        final Queue fresh;
        final Chunk freshChunk;
        final Outcomes stale;
        try (Smq smq = this.open()) {
            old = smq.declare("orders", QueueOptions.defaults());
            old.publish(List.of(msg("old-1"), msg("old-2")));
            oldChunk = old.pull(10, Duration.ZERO);
            smq.delete("orders");
            evaluate(old.settle(oldChunk.ackAll()));
            fresh = smq.declare("orders", QueueOptions.defaults());
            evaluate(new QueueCounts(0L, 0L, 0L));
            fresh.publish(msg("new-1"));
            freshChunk = fresh.pull(10, Duration.ZERO);
            stale = fresh.settle(oldChunk.ackAll());
            for (final Message m : oldChunk.messages()) {
                final Outcome assertionValue5Argument2;
                assertionValue5Argument2 = stale.byMessage().get(m.id());
                Assertions.assertEquals(
                        Outcome.STALE, assertionValue5Argument2, "By message should match the expected value.");
            }
            evaluate(new QueueCounts(0L, 1L, 0L));
            evaluate(fresh.settle(freshChunk.ackAll())
                    .byMessage()
                    .get(freshChunk.messages().getFirst().id()));
        }
    }

    @Test
    @DisplayName("삭제한 큐의 리스로 들어온 정산은 STALE이고 같은 이름으로 다시 선언한 큐는 새 큐다 — check 6")
    void aSettlementThatComesInAsALeaseOfADeletedQueueIsSTALEAndAQueueRedeclaredWithTheSameNameIsANewQueueCheck6()
            throws Exception {
        final Queue old;
        final Chunk oldChunk;
        final Queue fresh;
        final Chunk freshChunk;
        final QueueCounts assertionValue6Argument1;
        final QueueCounts assertionValue6Argument2;
        try (Smq smq = this.open()) {
            old = smq.declare("orders", QueueOptions.defaults());
            old.publish(List.of(msg("old-1"), msg("old-2")));
            oldChunk = old.pull(10, Duration.ZERO);
            smq.delete("orders");
            evaluate(old.settle(oldChunk.ackAll()));
            fresh = smq.declare("orders", QueueOptions.defaults());
            evaluate(new QueueCounts(0L, 0L, 0L));
            fresh.publish(msg("new-1"));
            freshChunk = fresh.pull(10, Duration.ZERO);
            evaluate(fresh.settle(oldChunk.ackAll()));
            assertionValue6Argument1 = new QueueCounts(0L, 1L, 0L);
            assertionValue6Argument2 = fresh.counts();
            Assertions.assertEquals(
                    assertionValue6Argument1, assertionValue6Argument2, "Counts should match the expected value.");
            evaluate(fresh.settle(freshChunk.ackAll())
                    .byMessage()
                    .get(freshChunk.messages().getFirst().id()));
        }
    }

    @Test
    @DisplayName("삭제한 큐의 리스로 들어온 정산은 STALE이고 같은 이름으로 다시 선언한 큐는 새 큐다 — check 7")
    void aSettlementThatComesInAsALeaseOfADeletedQueueIsSTALEAndAQueueRedeclaredWithTheSameNameIsANewQueueCheck7()
            throws Exception {
        final Queue old;
        final Chunk oldChunk;
        final Queue fresh;
        final Chunk freshChunk;
        final Outcome assertionValue7Argument2;
        try (Smq smq = this.open()) {
            old = smq.declare("orders", QueueOptions.defaults());
            old.publish(List.of(msg("old-1"), msg("old-2")));
            oldChunk = old.pull(10, Duration.ZERO);
            smq.delete("orders");
            evaluate(old.settle(oldChunk.ackAll()));
            fresh = smq.declare("orders", QueueOptions.defaults());
            evaluate(new QueueCounts(0L, 0L, 0L));
            fresh.publish(msg("new-1"));
            freshChunk = fresh.pull(10, Duration.ZERO);
            evaluate(fresh.settle(oldChunk.ackAll()));
            evaluate(new QueueCounts(0L, 1L, 0L));
            assertionValue7Argument2 = fresh.settle(freshChunk.ackAll())
                    .byMessage()
                    .get(freshChunk.messages().getFirst().id());
            Assertions.assertEquals(
                    Outcome.OK, assertionValue7Argument2, "By message should match the expected value.");
        }
    }

    @Test
    @DisplayName("리스 기한 전에는 다시 꺼낼 수 없다")
    void itCannotBeRetrievedBeforeTheLeasePeriodEnds() throws Exception {
        final Queue q;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(msg("a"));
        q.pull(1, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(9L));
        Assertions.assertTrue(q.pull(1, Duration.ZERO).isEmpty(), "Pulled chunk should be empty.");
    }

    @Test
    @DisplayName("리스가 만료된 메시지는 원래 id 자리로 돌아가 다시 꺼내지고 전달 횟수가 늘어난다 — expired Lease First Pull Starts At Delivery One")
    void expiredLeaseFirstPullStartsAtDeliveryOne() throws Exception {
        final Queue q;
        final Chunk first;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        first = q.pull(2, Duration.ZERO);
        Assertions.assertEquals(
                List.of(1, 1),
                first.messages().stream().map(Message::deliveryCount).toList(),
                "Messages should match the expected value.");
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(10, Duration.ZERO);
    }

    @Test
    @DisplayName("리스가 만료된 메시지는 원래 id 자리로 돌아가 다시 꺼내지고 전달 횟수가 늘어난다 — expired Lease Returns Messages In Original Id Order")
    void expiredLeaseReturnsMessagesInOriginalIdOrder() throws Exception {
        final Queue q;
        final List<MessageId> ids;
        final Chunk second;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        ids = q.publish(List.of(msg("a"), msg("b"), msg("c")));
        q.pull(2, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        second = q.pull(10, Duration.ZERO);
        Assertions.assertEquals(
                ids, second.messages().stream().map(Message::id).toList(), "Messages should match the expected value.");
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(10, Duration.ZERO);
    }

    @Test
    @DisplayName("리스가 만료된 메시지는 원래 id 자리로 돌아가 다시 꺼내지고 전달 횟수가 늘어난다 — expired Lease Redelivery Counts Increase")
    void expiredLeaseRedeliveryCountsIncrease() throws Exception {
        final Queue q;
        final Chunk second;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        q.pull(2, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        second = q.pull(10, Duration.ZERO);
        Assertions.assertEquals(
                List.of(2, 2, 1),
                second.messages().stream().map(Message::deliveryCount).toList(),
                "Messages should match the expected value.");
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(10, Duration.ZERO);
    }

    @Test
    @DisplayName("리스가 만료된 메시지는 원래 id 자리로 돌아가 다시 꺼내지고 전달 횟수가 늘어난다 — expired Lease Second Redelivery Counts Increase")
    void expiredLeaseSecondRedeliveryCountsIncrease() throws Exception {
        final Queue q;
        final Chunk third;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        q.pull(2, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(10, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        third = q.pull(10, Duration.ZERO);
        Assertions.assertEquals(
                List.of(3, 3, 2),
                third.messages().stream().map(Message::deliveryCount).toList(),
                "Messages should match the expected value.");
    }

    @Test
    @DisplayName("counts는 리스 중 개수를 돌려주고 기한이 지난 리스도 다시 꺼내기 전까지는 리스 중으로 센다 — leased Counts After Pull")
    void leasedCountsAfterPull() throws Exception {
        final Queue q;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        q.pull(2, Duration.ZERO);
        Assertions.assertEquals(new QueueCounts(1L, 2L, 0L), q.counts(), "Counts should match the expected value.");
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(1, Duration.ZERO);
        q.pull(2, Duration.ZERO);
    }

    @Test
    @DisplayName("counts는 리스 중 개수를 돌려주고 기한이 지난 리스도 다시 꺼내기 전까지는 리스 중으로 센다 — expired Leases Remain Counted Before Pull")
    void expiredLeasesRemainCountedBeforePull() throws Exception {
        final Queue q;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        q.pull(2, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        Assertions.assertEquals(new QueueCounts(1L, 2L, 0L), q.counts(), "Counts should match the expected value.");
        q.pull(1, Duration.ZERO);
        q.pull(2, Duration.ZERO);
    }

    @Test
    @DisplayName("counts는 리스 중 개수를 돌려주고 기한이 지난 리스도 다시 꺼내기 전까지는 리스 중으로 센다 — leased Counts After Redelivery")
    void leasedCountsAfterRedelivery() throws Exception {
        final Queue q;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        q.pull(2, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(1, Duration.ZERO);
        Assertions.assertEquals(new QueueCounts(1L, 2L, 0L), q.counts(), "Counts should match the expected value.");
        q.pull(2, Duration.ZERO);
    }

    @Test
    @DisplayName("counts는 리스 중 개수를 돌려주고 기한이 지난 리스도 다시 꺼내기 전까지는 리스 중으로 센다 — leased Counts After All Messages Pulled")
    void leasedCountsAfterAllMessagesPulled() throws Exception {
        final Queue q;
        q = this.open(Duration.ofSeconds(10L)).declare("q", QueueOptions.defaults());
        q.publish(List.of(msg("a"), msg("b"), msg("c")));
        q.pull(2, Duration.ZERO);
        this.clock.advance(Duration.ofSeconds(10L));
        q.pull(1, Duration.ZERO);
        q.pull(2, Duration.ZERO);
        Assertions.assertEquals(new QueueCounts(0L, 3L, 0L), q.counts(), "Counts should match the expected value.");
    }

    @Test
    @DisplayName("pull에서 덮어쓴 리스 시간이 청크의 기한과 만료 시점에 반영된다 — explicit Pull Lease Determines Deadline")
    void explicitPullLeaseDeterminesDeadline() throws Exception {
        final Queue q;
        final Chunk c;
        q = this.open(Duration.ofSeconds(60L)).declare("q", QueueOptions.defaults());
        q.publish(msg("a"));
        c = q.pull(1, Duration.ZERO, Duration.ofSeconds(5L));
        Assertions.assertEquals(
                T0.plusSeconds(5L), c.leaseDeadline(), "Lease deadline should match the expected value.");
        this.clock.advance(Duration.ofSeconds(5L));
    }

    @Test
    @DisplayName("pull에서 덮어쓴 리스 시간이 청크의 기한과 만료 시점에 반영된다 — explicit Pull Lease Determines Expiry")
    void explicitPullLeaseDeterminesExpiry() throws Exception {
        final Queue q;
        q = this.open(Duration.ofSeconds(60L)).declare("q", QueueOptions.defaults());
        q.publish(msg("a"));
        q.pull(1, Duration.ZERO, Duration.ofSeconds(5L));
        this.clock.advance(Duration.ofSeconds(5L));
        Assertions.assertEquals(
                2,
                q.pull(1, Duration.ZERO).messages().getFirst().deliveryCount(),
                "Delivery count should match the expected value.");
    }

    private static Throwable captureThrowable(final Runnable code) {
        try {
            code.run();
        } catch (Throwable t) {
            return t;
        }
        throw new AssertionError("Expected an exception to be thrown.");
    }

    private static void evaluate(@Nullable final Object ignored) {}

    private static void evaluatePmdArgument(@Nullable final Object ignored) {}
}
