package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.nullboundary.Nulls.nullOf;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ArgumentChecksTest {

    @Test
    @DisplayName("헤더 값이 UTF-8로 인코딩되지 않으면 거부한다")
    void aHeaderValueThatIsNotValidUtf8IsRejected() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of("k", "\ud800")),
                "A header value with a lone surrogate must be rejected.");
    }

    @Test
    @DisplayName("짝이 없는 surrogate를 헤더에 허용하지 않는다")
    void unpairedSurrogatesAreNotAllowedInTheHeader() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new OutgoingMessage(Payload.empty(), Map.of("?", "one", "\ud800", "two"), Duration.ZERO),
                "Construction should throw IllegalArgumentException.");
    }

    @Test
    @DisplayName("지연이 null이면 거부한다")
    void aNullDelayIsRejected() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new OutgoingMessage(Payload.copyOf(new byte[] {1}), Map.of(), nullOf(Duration.class)),
                "A null delay must be rejected.");
    }

    @Test
    @DisplayName("큐 이름이 null이면 거부한다")
    void aNullQueueNameIsRejected() {
        assertThrows(
                IllegalArgumentException.class,
                () -> Validation.queueName(nullOf(String.class)),
                "A null queue name must be rejected.");
    }

    @Test
    @DisplayName("lock 대기 하한이 음수면 거부한다")
    void aNegativeLockWaitFloorIsRejected() {
        final Smq.SqliteBuilder builder;
        builder = Smq.sqlite(Path.of("unused.db"));
        assertThrows(
                IllegalArgumentException.class,
                () -> builder.lockWaitFloor(Duration.ofMillis(-1)),
                "A negative lock wait floor must be rejected.");
    }

    @Test
    @DisplayName("리스너 옵션은 최소 한도와 0 재시도 지연을 허용한다")
    void listenerOptionsAcceptMinimumLimits() {
        assertEquals(
                1,
                new ListenerOptions(1, 1, Duration.ZERO).concurrency(),
                "Minimum concurrency, chunk size, and zero retry delay must be accepted.");
    }

    @Test
    @DisplayName("리스너 옵션은 최대 재시도 지연을 허용한다")
    void listenerOptionsAcceptMaximumRetryDelay() {
        assertEquals(
                Validation.MAX_DELAY_OR_LEASE,
                new ListenerOptions(1, 1, Validation.MAX_DELAY_OR_LEASE).retryDelay(),
                "Maximum allowed retry delay must be accepted.");
    }

    @Test
    @DisplayName("리스너 동시성이 1 미만이면 거부한다")
    void listenerOptionsRejectZeroConcurrency() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new ListenerOptions(0, 1, Duration.ZERO),
                "Zero concurrency must be rejected.");
    }

    @Test
    @DisplayName("리스너 청크 크기가 1 미만이면 거부한다")
    void listenerOptionsRejectZeroChunkSize() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new ListenerOptions(1, 0, Duration.ZERO),
                "Zero chunk size must be rejected.");
    }

    @Test
    @DisplayName("리스너 재시도 지연이 음수면 거부한다")
    void listenerOptionsRejectNegativeRetryDelay() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new ListenerOptions(1, 1, Duration.ofNanos(-1)),
                "Negative retry delay must be rejected.");
    }

    @Test
    @DisplayName("리스너 재시도 지연이 최대치를 넘으면 거부한다")
    void listenerOptionsRejectRetryDelayAboveMaximum() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new ListenerOptions(1, 1, Validation.MAX_DELAY_OR_LEASE.plusNanos(1)),
                "Retry delay above the maximum must be rejected.");
    }

    @Test
    @DisplayName("리스너 최대 재시도 지연이 재시도 지연보다 짧으면 거부한다")
    void listenerOptionsRejectMaximumRetryDelayShorterThanRetryDelay() {
        assertThrows(
                IllegalArgumentException.class,
                () -> listenerOptions(Duration.ofSeconds(2), Duration.ofSeconds(1)),
                "A maximum retry delay below the retry delay must be rejected.");
    }

    @Test
    @DisplayName("리스너 최대 재시도 지연이 최대치를 넘으면 거부한다")
    void listenerOptionsRejectMaximumRetryDelayAboveMaximum() {
        assertThrows(
                IllegalArgumentException.class,
                () -> listenerOptions(Duration.ZERO, Validation.MAX_DELAY_OR_LEASE.plusNanos(1)),
                "A maximum retry delay above the limit must be rejected.");
    }

    @Test
    @DisplayName("리스너 최대 재시도 지연이 null이면 거부한다")
    void listenerOptionsRejectNullMaximumRetryDelay() {
        assertThrows(
                NullPointerException.class,
                () -> listenerOptions(Duration.ZERO, nullOf(Duration.class)),
                "A null maximum retry delay must be rejected.");
    }

    @Test
    @DisplayName("재시도 지연은 전달마다 두 배로 늘고 최대 재시도 지연에서 멈춘다")
    void retryDelayDoublesUpToItsMaximum() {
        final ListenerOptions options;
        options = listenerOptions(Duration.ofNanos(1), Duration.ofNanos(5));
        assertEquals(
                List.of(Duration.ofNanos(1), Duration.ofNanos(2), Duration.ofNanos(4), Duration.ofNanos(5)),
                Stream.of(1, 2, 3, 4).map(options::retryDelayAfter).toList(),
                "The retry delay must double with each delivery and stop at its maximum.");
    }

    private static ListenerOptions listenerOptions(final Duration retryDelay, final Duration maxRetryDelay) {
        return new ListenerOptions(
                1, 1, retryDelay, maxRetryDelay, Duration.ofSeconds(30), ListenerObserver.ignoring());
    }
}
