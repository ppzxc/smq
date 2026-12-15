package io.github.ppzxc.smq;

import static java.util.Objects.requireNonNull;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(60L)
class SqliteSnapshotConcurrencyTest {

    @TempDir
    Path dir;

    private Smq open() {
        return Smq.sqlite(this.dir.resolve("smq.db")).open();
    }

    private static OutgoingMessage msg(final String s) {
        return OutgoingMessage.of(s.getBytes(StandardCharsets.UTF_8));
    }

    private static Connection external(final Path file) throws SQLException {
        return DriverManager.getConnection("jdbc:sqlite:" + file);
    }

    private static String scalar(final Connection c, final String sql) throws SQLException {
        try (Statement s = c.createStatement();
                ResultSet r = s.executeQuery(sql)) {
            if (!r.next()) {
                throw new AssertionError("Expected a query result row");
            }
            return r.getString(1);
        }
    }

    private Set<String> names(final Path directory) throws IOException {
        try (Stream<Path> entries = Files.list(directory)) {
            return entries.<String>map(e -> requireNonNull(e.getFileName()).toString())
                    .collect(Collectors.toSet());
        }
    }

    @Test
    @DisplayName("스냅샷을 뜨는 동안 발행이 이어져도 스냅샷은 일관되고 모든 발행이 끝내 성공한다 — check 1")
    void evenIfPublishingContinuesWhileTakingASnapshotTheSnapshotRemainsConsistentAndAllPublishingUltimatelySucceeds()
            throws InterruptedException, SQLException {
        final PublishSnapshotRun run;
        run = this.runPublishDuringSnapshot();
        Assertions.assertNull(run.roundFailure(), "Failure should be null.");
    }

    @Test
    @DisplayName("스냅샷을 뜨는 동안 발행이 이어져도 스냅샷은 일관되고 모든 발행이 끝내 성공한다 — check 2")
    void
            evenIfPublishingContinuesWhileTakingASnapshotTheSnapshotRemainsConsistentAndAllPublishingUltimatelySucceedsCheck2()
                    throws InterruptedException, SQLException {
        final PublishSnapshotRun run;
        run = this.runPublishDuringSnapshot();
        Assertions.assertEquals("ok", run.integrity(), "Scalar should match the expected value.");
    }

    @Test
    @DisplayName("스냅샷을 뜨는 동안 발행이 이어져도 스냅샷은 일관되고 모든 발행이 끝내 성공한다 — check 3")
    void
            evenIfPublishingContinuesWhileTakingASnapshotTheSnapshotRemainsConsistentAndAllPublishingUltimatelySucceedsCheck3()
                    throws InterruptedException, SQLException {
        final PublishSnapshotRun run;
        run = this.runPublishDuringSnapshot();
        Assertions.assertTrue(run.lowerBoundOk(), run.lowerBoundMessage());
    }

    @Test
    @DisplayName("스냅샷을 뜨는 동안 발행이 이어져도 스냅샷은 일관되고 모든 발행이 끝내 성공한다 — check 4")
    void
            evenIfPublishingContinuesWhileTakingASnapshotTheSnapshotRemainsConsistentAndAllPublishingUltimatelySucceedsCheck4()
                    throws InterruptedException, SQLException {
        final PublishSnapshotRun run;
        run = this.runPublishDuringSnapshot();
        Assertions.assertTrue(run.upperBoundOk(), run.upperBoundMessage());
    }

    @Test
    @DisplayName("스냅샷을 뜨는 동안 발행이 이어져도 스냅샷은 일관되고 모든 발행이 끝내 성공한다 — check 5")
    void
            evenIfPublishingContinuesWhileTakingASnapshotTheSnapshotRemainsConsistentAndAllPublishingUltimatelySucceedsCheck5()
                    throws InterruptedException, SQLException {
        final PublishSnapshotRun run;
        run = this.runPublishDuringSnapshot();
        Assertions.assertNull(run.finalFailure(), "Failure should be null.");
    }

    @Test
    @DisplayName("스냅샷을 뜨는 동안 발행이 이어져도 스냅샷은 일관되고 모든 발행이 끝내 성공한다 — check 6")
    void
            evenIfPublishingContinuesWhileTakingASnapshotTheSnapshotRemainsConsistentAndAllPublishingUltimatelySucceedsCheck6()
                    throws InterruptedException, SQLException {
        final PublishSnapshotRun run;
        run = this.runPublishDuringSnapshot();
        Assertions.assertEquals(run.expectedReady(), run.actualReady(), "Ready should match the expected value.");
    }

    @Test
    @DisplayName("스냅샷 도중 다른 스레드가 close를 불러도 스냅샷은 완전한 파일로 끝난다 — check 1")
    void evenIfAnotherThreadCallsCloseDuringTheSnapshotTheSnapshotEndsAsACompleteFile()
            throws IOException, InterruptedException, SQLException {
        final CloseSnapshotRun run;
        run = this.runCloseDuringSnapshot();
        Assertions.assertFalse(run.stillAlive(), "스냅샷이 끝나지 않았다");
    }

    @Test
    @DisplayName("스냅샷 도중 다른 스레드가 close를 불러도 스냅샷은 완전한 파일로 끝난다 — check 2")
    void evenIfAnotherThreadCallsCloseDuringTheSnapshotTheSnapshotEndsAsACompleteFileCheck2()
            throws IOException, InterruptedException, SQLException {
        final CloseSnapshotRun run;
        run = this.runCloseDuringSnapshot();
        if (run.observed()) {
            Assertions.assertNull(run.failure(), "스냅샷이 도는 중 close를 불러도 스냅샷은 성공해야 한다");
        }
    }

    @Test
    @DisplayName("스냅샷 도중 다른 스레드가 close를 불러도 스냅샷은 완전한 파일로 끝난다 — check 3")
    void evenIfAnotherThreadCallsCloseDuringTheSnapshotTheSnapshotEndsAsACompleteFileCheck3()
            throws IOException, InterruptedException, SQLException {
        final CloseSnapshotRun run;
        run = this.runCloseDuringSnapshot();
        if (run.failure() == null) {
            Assertions.assertEquals("ok", run.integrity(), "Scalar should match the expected value.");
        }
    }

    @Test
    @DisplayName("스냅샷 도중 다른 스레드가 close를 불러도 스냅샷은 완전한 파일로 끝난다 — check 4")
    void evenIfAnotherThreadCallsCloseDuringTheSnapshotTheSnapshotEndsAsACompleteFileCheck4()
            throws IOException, InterruptedException, SQLException {
        final CloseSnapshotRun run;
        run = this.runCloseDuringSnapshot();
        if (run.failure() == null) {
            Assertions.assertEquals(
                    String.valueOf(4000), run.snapshotRows(), "Scalar should match the expected value.");
        }
    }

    @Test
    @DisplayName("스냅샷 도중 다른 스레드가 close를 불러도 스냅샷은 완전한 파일로 끝난다 — check 5")
    void evenIfAnotherThreadCallsCloseDuringTheSnapshotTheSnapshotEndsAsACompleteFileCheck5()
            throws IOException, InterruptedException, SQLException {
        final CloseSnapshotRun run;
        run = this.runCloseDuringSnapshot();
        if (run.failure() == null) {
            Assertions.assertEquals(
                    Set.of("smq.db", "smq.db.lock", "snap.db"),
                    run.namesWithoutWal(),
                    "Without wal should match the expected value.");
        }
    }

    @Test
    @DisplayName("스냅샷 도중 다른 스레드가 close를 불러도 스냅샷은 완전한 파일로 끝난다 — check 6")
    void evenIfAnotherThreadCallsCloseDuringTheSnapshotTheSnapshotEndsAsACompleteFileCheck6()
            throws IOException, InterruptedException, SQLException {
        final CloseSnapshotRun run;
        run = this.runCloseDuringSnapshot();
        if (run.failure() != null) {
            Assertions.assertFalse(run.targetExists(), "Target should not exist.");
        }
    }

    @Test
    @DisplayName("스냅샷 도중 다른 스레드가 close를 불러도 스냅샷은 완전한 파일로 끝난다 — check 7")
    void evenIfAnotherThreadCallsCloseDuringTheSnapshotTheSnapshotEndsAsACompleteFileCheck7()
            throws IOException, InterruptedException, SQLException {
        final CloseSnapshotRun run;
        run = this.runCloseDuringSnapshot();
        if (run.failure() != null) {
            Assertions.assertEquals(
                    Set.of("smq.db", "smq.db.lock"),
                    run.namesWithoutWal(),
                    "Without wal should match the expected value.");
        }
    }

    private PublishSnapshotRun runPublishDuringSnapshot() throws InterruptedException, SQLException {
        final int initial;
        final int rounds;
        final byte[] big;
        final AtomicInteger published;
        final AtomicBoolean stop;
        final AtomicReference<Throwable> failure;
        @Nullable Throwable roundFailure;
        String integrity;
        boolean lowerOk;
        String lowerMessage;
        boolean upperOk;
        String upperMessage;
        initial = 1000;
        rounds = 5;
        big = new byte[16_384];
        published = new AtomicInteger();
        stop = new AtomicBoolean();
        failure = new AtomicReference<>();
        roundFailure = null;
        integrity = "ok";
        lowerOk = true;
        lowerMessage = "";
        upperOk = true;
        upperMessage = "";
        try (Smq smq = this.open()) {
            final Queue q;
            final Thread publisher;
            q = smq.declare("orders", QueueOptions.defaults());
            q.publish(bulkMessages(initial, big));
            publisher = startPublisher(q, published, stop, failure);
            try {
                for (int round = 0; round < rounds; round++) {
                    final Path target;
                    final int before;
                    final int after;
                    final RoundSnapshot obs;
                    awaitPublishedProgress(published, failure);
                    roundFailure = firstNonNull(roundFailure, failure.get());
                    target = this.dir.resolve("snap" + round + ".db");
                    before = published.get();
                    smq.snapshot(target);
                    after = published.get();
                    obs = readRoundSnapshot(target);
                    integrity = "ok".equals(obs.integrity()) ? integrity : obs.integrity();
                    if (lowerOk && obs.count() < initial + before) {
                        lowerOk = false;
                        lowerMessage = "snapshot=" + obs.count() + " before=" + before;
                    }
                    if (upperOk && obs.count() > initial + after + 1) {
                        upperOk = false;
                        upperMessage = "snapshot=" + obs.count() + " after=" + after;
                    }
                }
            } finally {
                stop.set(true);
                publisher.join();
            }
            return new PublishSnapshotRun(
                    roundFailure,
                    integrity,
                    lowerOk,
                    lowerMessage,
                    upperOk,
                    upperMessage,
                    failure.get(),
                    initial + published.get(),
                    q.counts().ready());
        }
    }

    private CloseSnapshotRun runCloseDuringSnapshot() throws IOException, InterruptedException, SQLException {
        final int rows;
        final byte[] big;
        final Path target;
        final AtomicReference<Throwable> failure;
        final boolean observed;
        final boolean stillAlive;
        final @Nullable String integrity;
        final @Nullable String snapshotRows;
        rows = 4000;
        big = new byte[16_384];
        target = this.dir.resolve("snap.db");
        failure = new AtomicReference<>();
        try (Smq smq = this.open()) {
            final Thread snapshotter;
            smq.declare("orders", QueueOptions.defaults()).publish(bulkMessages(rows, big));
            snapshotter = new Thread(() -> smq.snapshot(target));
            snapshotter.setUncaughtExceptionHandler((thread, error) -> failure.set(error));
            snapshotter.start();
            observed = this.awaitSnapshotInProgress(snapshotter, failure);
            smq.close();
            snapshotter.join(Duration.ofSeconds(30L));
            stillAlive = snapshotter.isAlive();
        }
        if (failure.get() == null) {
            try (Connection c = external(target)) {
                integrity = scalar(c, "PRAGMA integrity_check");
                snapshotRows = scalar(c, "SELECT count(*) FROM message");
            }
        } else {
            integrity = null;
            snapshotRows = null;
        }
        return new CloseSnapshotRun(
                stillAlive,
                observed,
                failure.get(),
                integrity,
                snapshotRows,
                withoutWal(this.names(this.dir)),
                Files.exists(target));
    }

    private boolean awaitSnapshotInProgress(final Thread snapshotter, final AtomicReference<Throwable> failure)
            throws IOException {
        final long deadline;
        deadline = System.nanoTime() + Duration.ofSeconds(5L).toNanos();
        while (failure.get() == null && snapshotter.isAlive() && System.nanoTime() < deadline) {
            if (this.snapshotInProgress()) {
                return true;
            }
            Thread.onSpinWait();
        }
        return false;
    }

    private static List<OutgoingMessage> bulkMessages(final int count, final byte[] payload) {
        final List<OutgoingMessage> bulk;
        bulk = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            bulk.add(OutgoingMessage.of(payload));
        }
        return bulk;
    }

    private static Thread startPublisher(
            final Queue q,
            final AtomicInteger published,
            final AtomicBoolean stop,
            final AtomicReference<Throwable> failure) {
        final Thread publisher;
        publisher = new Thread(() -> {
            while (!stop.get()) {
                q.publish(msg("p"));
                published.incrementAndGet();
            }
        });
        publisher.setUncaughtExceptionHandler((thread, error) -> failure.set(error));
        publisher.start();
        return publisher;
    }

    private static void awaitPublishedProgress(
            final AtomicInteger published, final AtomicReference<Throwable> failure) {
        final int progressed;
        progressed = published.get();
        while (published.get() == progressed && failure.get() == null) {
            Thread.onSpinWait();
        }
    }

    private static @Nullable Throwable firstNonNull(
            final @Nullable Throwable current, final @Nullable Throwable candidate) {
        return current != null ? current : candidate;
    }

    private static RoundSnapshot readRoundSnapshot(final Path target) throws SQLException {
        try (Connection c = external(target)) {
            return new RoundSnapshot(
                    scalar(c, "PRAGMA integrity_check"), Integer.parseInt(scalar(c, "SELECT count(*) FROM message")));
        }
    }

    private boolean snapshotInProgress() throws IOException {
        try (Stream<Path> entries = Files.list(this.dir)) {
            return entries.anyMatch(e -> {
                final String name;
                name = requireNonNull(e.getFileName()).toString();
                try {
                    return name.startsWith("smq-snapshot-") && Files.size(e) > 0L;
                } catch (IOException gone) {
                    return false;
                }
            });
        }
    }

    private static Set<String> withoutWal(final Set<String> names) {
        return names.stream().filter(n -> !n.endsWith("-wal")).collect(Collectors.toSet());
    }

    private record RoundSnapshot(String integrity, int count) {}

    private record PublishSnapshotRun(
            @Nullable Throwable roundFailure,
            String integrity,
            boolean lowerBoundOk,
            String lowerBoundMessage,
            boolean upperBoundOk,
            String upperBoundMessage,
            @Nullable Throwable finalFailure,
            long expectedReady,
            long actualReady) {}

    private record CloseSnapshotRun(
            boolean stillAlive,
            boolean observed,
            @Nullable Throwable failure,
            @Nullable String integrity,
            @Nullable String snapshotRows,
            Set<String> namesWithoutWal,
            boolean targetExists) {}
}
