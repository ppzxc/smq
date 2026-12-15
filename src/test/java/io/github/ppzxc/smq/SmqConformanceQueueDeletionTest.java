package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.CallResults.evaluate;

import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@Timeout(60L)
abstract class SmqConformanceQueueDeletionTest extends SmqConformanceFixture {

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
        try (Smq smq = this.queueWithMessagesForDeletion(); ) {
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
        try (Smq smq = this.queueWithMessagesForDeletion(); ) {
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
        try (Smq smq = this.queueWithMessagesForDeletion(); ) {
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
        try (Smq smq = this.deadLetterReferenceScenario(); ) {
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
        try (Smq smq = this.deadLetterReferenceScenario(); ) {
            this.deleteReferencedDeadQueue(smq);
            Assertions.assertEquals("dead", smq.queue("dead").name(), "The referenced queue should remain.");
        }
    }

    @Test
    @DisplayName("참조 큐를 지운 뒤 dead letter 큐도 삭제할 수 있다")
    void deadLetterQueueCanBeDeletedAfterRemovingReference() {
        try (Smq smq = this.deadLetterReferenceScenario(); ) {
            smq.delete("orders");
            Assertions.assertTrue(smq.delete("dead"), "The unreferenced queue should be deleted.");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"b", "c"})
    @DisplayName("dead letter 큐 연쇄에서 참조 중인 큐는 지울 수 없다")
    void referencedDeadLetterQueueCannotBeDeleted(final String name) {
        try (Smq smq = this.open(); ) {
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
        try (Smq smq = this.open(); ) {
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
        try (Smq smq = this.open(); ) {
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
        try (Smq smq = this.open(); ) {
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
        try (Smq smq = this.open(); ) {
            q = smq.declare("orders", QueueOptions.defaults());
            smq.delete("orders");
            Assertions.assertThrows(
                    QueueNotFoundException.class, q::counts, "Counts should throw QueueNotFoundException.");
        }
    }

    @Test
    @DisplayName("삭제한 큐의 리스로 들어온 정산은 STALE이고 같은 이름으로 다시 선언한 큐는 새 큐다 — check 1")
    void aSettlementThatComesInAsALeaseOfADeletedQueueIsSTALEAndAQueueRedeclaredWithTheSameNameIsANewQueueCheck1()
            throws InterruptedException {
        final Queue old;
        final Chunk oldChunk;
        final int assertionValue1Argument2;
        final Queue fresh;
        final Chunk freshChunk;
        try (Smq smq = this.open(); ) {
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
            throws InterruptedException {
        final Queue old;
        final Chunk oldChunk;
        final Outcomes afterDelete;
        final Queue fresh;
        final Chunk freshChunk;
        try (Smq smq = this.open(); ) {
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
            throws InterruptedException {
        final Queue old;
        final Chunk oldChunk;
        final Queue fresh;
        final QueueCounts assertionValue3Argument1;
        final QueueCounts assertionValue3Argument2;
        final Chunk freshChunk;
        try (Smq smq = this.open(); ) {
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
            throws InterruptedException {
        final Queue old;
        final Chunk oldChunk;
        final Queue fresh;
        final Chunk freshChunk;
        final String assertionValue4Argument2;
        try (Smq smq = this.open(); ) {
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
            throws InterruptedException {
        final Queue old;
        final Chunk oldChunk;
        final Queue fresh;
        final Chunk freshChunk;
        final Outcomes stale;
        try (Smq smq = this.open(); ) {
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
            throws InterruptedException {
        final Queue old;
        final Chunk oldChunk;
        final Queue fresh;
        final Chunk freshChunk;
        final QueueCounts assertionValue6Argument1;
        final QueueCounts assertionValue6Argument2;
        try (Smq smq = this.open(); ) {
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
            throws InterruptedException {
        final Queue old;
        final Chunk oldChunk;
        final Queue fresh;
        final Chunk freshChunk;
        final Outcome assertionValue7Argument2;
        try (Smq smq = this.open(); ) {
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
}
