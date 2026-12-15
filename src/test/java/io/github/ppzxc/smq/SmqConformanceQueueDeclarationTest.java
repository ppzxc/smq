package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.CallResults.captureThrowable;
import static io.github.ppzxc.smq.CallResults.evaluatePmdArgument;
import static io.github.ppzxc.smq.TypeCasts.requireType;

import io.github.ppzxc.smq.testing.ClosedOperation;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

@Timeout(60L)
abstract class SmqConformanceQueueDeclarationTest extends SmqConformanceFixture {

    @Test
    @DisplayName("열고 try with resources로 닫을 수 있다")
    void itCanBeOpenedAndClosedUsingTryWithResources() {
        try (Smq smq = this.open()) {
            Assertions.assertNotNull(smq, "Queue manager should be present.");
        }
    }

    @Test
    @DisplayName("닫힌 뒤 큐 선언은 실패한다")
    void queueDeclarationFailsAfterClosing() {
        try (Smq smq = this.open(); ) {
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
    void afterClosingQueryAndQueueOperationsFail(final ClosedOperation operation) throws InterruptedException {
        final Queue q;
        final Chunk chunk;
        final Chunk empty;
        final Executable call;
        final Class<? extends RuntimeException> expected;
        try (Smq smq = this.open(); ) {
            q = smq.declare("q", QueueOptions.defaults());
            q.publish(msg("a"));
            chunk = q.pull(1, Duration.ZERO);
            empty = q.pull(1, Duration.ZERO);
            smq.close();
            call = operation.call(smq, q, chunk, empty, this.dir);
            expected = operation.expected();
            Assertions.assertThrows(
                    expected, call, "The operation should reject the closed queue or invalid argument.");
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
        try (Smq smq = this.declaredQueueManager(); ) {
            Assertions.assertThrows(
                    QueueNotFoundException.class, () -> smq.queue("missing"), "A missing queue lookup should fail.");
        }
    }

    private static List<String> invalidQueueNames() {
        return List.of("", "has space", "a/b", "x".repeat(201));
    }

    @ParameterizedTest
    @MethodSource("invalidQueueNames")
    @DisplayName("잘못된 이름으로 큐를 선언할 수 없다")
    void invalidQueueNamesCannotBeDeclared(final String name) {
        try (Smq smq = this.open(); ) {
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
        try (Smq smq = this.open(); ) {
            Assertions.assertThrows(
                    IllegalArgumentException.class,
                    () -> smq.queue(name),
                    "Looking up an invalid queue name should fail.");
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
    void redeclaredQueueRetainsOptions() {
        final QueueOptions options;
        final Queue first;
        final Queue again;
        try (Smq smq = this.open(); ) {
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
    void lookupAfterRedeclarationRetainsOptions() {
        final QueueOptions options;
        final Queue first;
        try (Smq smq = this.open(); ) {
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
    void redeclarationPreservesMessages() {
        final QueueOptions options;
        final Queue first;
        final Queue again;
        try (Smq smq = this.open(); ) {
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
        try (Smq smq = this.open(); ) {
            smq.declare("dead", QueueOptions.defaults());
            existing = QueueOptions.defaults().maxDeliveries(3, "dead");
            requested = QueueOptions.defaults().maxDeliveries(5, "dead");
            smq.declare("orders", existing);
            final var assertionValue6 = captureThrowable(() -> smq.declare("orders", requested));
            Assertions.assertInstanceOf(
                    QueueDeclarationConflictException.class,
                    assertionValue6,
                    "Declare should throw QueueDeclarationConflictException.");
            e = requireType(assertionValue6, QueueDeclarationConflictException.class);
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
        try (Smq smq = this.open(); ) {
            smq.declare("dead", QueueOptions.defaults());
            existing = QueueOptions.defaults().maxDeliveries(3, "dead");
            requested = QueueOptions.defaults().maxDeliveries(5, "dead");
            smq.declare("orders", existing);
            final var assertionValue6 = captureThrowable(() -> smq.declare("orders", requested));
            e = requireType(assertionValue6, QueueDeclarationConflictException.class);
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
        try (Smq smq = this.open(); ) {
            smq.declare("dead", QueueOptions.defaults());
            existing = QueueOptions.defaults().maxDeliveries(3, "dead");
            requested = QueueOptions.defaults().maxDeliveries(5, "dead");
            smq.declare("orders", existing);
            final var assertionValue6 = captureThrowable(() -> smq.declare("orders", requested));
            e = requireType(assertionValue6, QueueDeclarationConflictException.class);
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
        try (Smq smq = this.open(); ) {
            smq.declare("dead", QueueOptions.defaults());
            existing = QueueOptions.defaults().maxDeliveries(3, "dead");
            requested = QueueOptions.defaults().maxDeliveries(5, "dead");
            smq.declare("orders", existing);
            final var assertionValue6 = captureThrowable(() -> smq.declare("orders", requested));
            e = requireType(assertionValue6, QueueDeclarationConflictException.class);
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
        try (Smq smq = this.open(); ) {
            smq.declare("dead", QueueOptions.defaults());
            existing = QueueOptions.defaults().maxDeliveries(3, "dead");
            requested = QueueOptions.defaults().maxDeliveries(5, "dead");
            smq.declare("orders", existing);
            final var assertionValue6 = captureThrowable(() -> smq.declare("orders", requested));
            e = requireType(assertionValue6, QueueDeclarationConflictException.class);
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
        try (Smq smq = this.open(); ) {
            smq.declare("dead", QueueOptions.defaults());
            existing = QueueOptions.defaults().maxDeliveries(3, "dead");
            requested = QueueOptions.defaults().maxDeliveries(5, "dead");
            smq.declare("orders", existing);
            final var assertionValue6 = captureThrowable(() -> smq.declare("orders", requested));
            e = requireType(assertionValue6, QueueDeclarationConflictException.class);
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
        try (Smq smq = this.open(); ) {
            smq.declare("dead", QueueOptions.defaults());
            q = smq.declare("orders", QueueOptions.defaults().deadLetterQueue("dead"));
            Assertions.assertTrue(
                    q.options().maxDeliveries().isEmpty(), "The declared queue should have no delivery limit.");
        }
    }

    @Test
    @DisplayName("최대 전달 횟수를 지정하지 않아도 dead letter 큐는 저장된다")
    void declaredQueueRetainsDeadLetterWithoutDeliveryLimit() {
        try (Smq smq = this.open(); ) {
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
        try (Smq smq = this.open(); ) {
            final var assertionValue5 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders")));
            Assertions.assertInstanceOf(
                    IllegalArgumentException.class, assertionValue5, "Declare should throw IllegalArgumentException.");
            final var assertionValue4 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "orders")));
            evaluatePmdArgument(assertionValue4);
            final var assertionValue3 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "missing")));
            e = requireType(assertionValue3, QueueNotFoundException.class);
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
        try (Smq smq = this.open(); ) {
            final var assertionValue5 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders")));
            evaluatePmdArgument(assertionValue5);
            final var assertionValue4 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "orders")));
            Assertions.assertInstanceOf(
                    IllegalArgumentException.class, assertionValue4, "Declare should throw IllegalArgumentException.");
            final var assertionValue3 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "missing")));
            e = requireType(assertionValue3, QueueNotFoundException.class);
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
        try (Smq smq = this.open(); ) {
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
            e = requireType(assertionValue3, QueueNotFoundException.class);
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
        try (Smq smq = this.open(); ) {
            final var assertionValue5 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders")));
            evaluatePmdArgument(assertionValue5);
            final var assertionValue4 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "orders")));
            evaluatePmdArgument(assertionValue4);
            final var assertionValue3 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "missing")));
            e = requireType(assertionValue3, QueueNotFoundException.class);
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
        try (Smq smq = this.open(); ) {
            final var assertionValue5 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().deadLetterQueue("orders")));
            evaluatePmdArgument(assertionValue5);
            final var assertionValue4 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "orders")));
            evaluatePmdArgument(assertionValue4);
            final var assertionValue3 = captureThrowable(
                    () -> smq.declare("orders", QueueOptions.defaults().maxDeliveries(3, "missing")));
            e = requireType(assertionValue3, QueueNotFoundException.class);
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
        try (Smq smq = this.open(); ) {
            single = QueueOptions.defaults().singleActiveConsumer(true);
            q = smq.declare("ordered", single);
            final var assertionValue7Argument1 = q.options().singleActiveConsumer();
            Assertions.assertTrue(assertionValue7Argument1, "Single active consumer mode should be enabled.");
            final var assertionValue6Argument1 = smq.queue("ordered").options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue6Argument1);
            final var assertionValue5Argument2 = smq.declare("ordered", single).options();
            evaluatePmdArgument(assertionValue5Argument2);
            final var assertionValue4 = captureThrowable(() -> smq.declare("ordered", QueueOptions.defaults()));
            e = requireType(assertionValue4, QueueDeclarationConflictException.class);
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
        try (Smq smq = this.open(); ) {
            single = QueueOptions.defaults().singleActiveConsumer(true);
            q = smq.declare("ordered", single);
            final var assertionValue7Argument1 = q.options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue7Argument1);
            final var assertionValue6Argument1 = smq.queue("ordered").options().singleActiveConsumer();
            Assertions.assertTrue(assertionValue6Argument1, "Single active consumer mode should be enabled.");
            final var assertionValue5Argument2 = smq.declare("ordered", single).options();
            evaluatePmdArgument(assertionValue5Argument2);
            final var assertionValue4 = captureThrowable(() -> smq.declare("ordered", QueueOptions.defaults()));
            e = requireType(assertionValue4, QueueDeclarationConflictException.class);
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
        try (Smq smq = this.open(); ) {
            single = QueueOptions.defaults().singleActiveConsumer(true);
            q = smq.declare("ordered", single);
            final var assertionValue7Argument1 = q.options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue7Argument1);
            final var assertionValue6Argument1 = smq.queue("ordered").options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue6Argument1);
            final var assertionValue5Argument2 = smq.declare("ordered", single).options();
            Assertions.assertEquals(single, assertionValue5Argument2, "Options should match the expected value.");
            final var assertionValue4 = captureThrowable(() -> smq.declare("ordered", QueueOptions.defaults()));
            e = requireType(assertionValue4, QueueDeclarationConflictException.class);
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
        try (Smq smq = this.open(); ) {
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
            e = requireType(assertionValue4, QueueDeclarationConflictException.class);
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
        try (Smq smq = this.open(); ) {
            single = QueueOptions.defaults().singleActiveConsumer(true);
            q = smq.declare("ordered", single);
            final var assertionValue7Argument1 = q.options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue7Argument1);
            final var assertionValue6Argument1 = smq.queue("ordered").options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue6Argument1);
            final var assertionValue5Argument2 = smq.declare("ordered", single).options();
            evaluatePmdArgument(assertionValue5Argument2);
            final var assertionValue4 = captureThrowable(() -> smq.declare("ordered", QueueOptions.defaults()));
            e = requireType(assertionValue4, QueueDeclarationConflictException.class);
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
        try (Smq smq = this.open(); ) {
            single = QueueOptions.defaults().singleActiveConsumer(true);
            q = smq.declare("ordered", single);
            final var assertionValue7Argument1 = q.options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue7Argument1);
            final var assertionValue6Argument1 = smq.queue("ordered").options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue6Argument1);
            final var assertionValue5Argument2 = smq.declare("ordered", single).options();
            evaluatePmdArgument(assertionValue5Argument2);
            final var assertionValue4 = captureThrowable(() -> smq.declare("ordered", QueueOptions.defaults()));
            e = requireType(assertionValue4, QueueDeclarationConflictException.class);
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
        try (Smq smq = this.open(); ) {
            single = QueueOptions.defaults().singleActiveConsumer(true);
            q = smq.declare("ordered", single);
            final var assertionValue7Argument1 = q.options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue7Argument1);
            final var assertionValue6Argument1 = smq.queue("ordered").options().singleActiveConsumer();
            evaluatePmdArgument(assertionValue6Argument1);
            final var assertionValue5Argument2 = smq.declare("ordered", single).options();
            evaluatePmdArgument(assertionValue5Argument2);
            final var assertionValue4 = captureThrowable(() -> smq.declare("ordered", QueueOptions.defaults()));
            e = requireType(assertionValue4, QueueDeclarationConflictException.class);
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
}
