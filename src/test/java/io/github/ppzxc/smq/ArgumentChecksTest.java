package io.github.ppzxc.smq;

import static io.github.ppzxc.smq.Nulls.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ArgumentChecksTest {

    @Test
    @DisplayName("헤더 값이 UTF-8로 인코딩되지 않으면 거부한다")
    void aHeaderValueThatIsNotValidUtf8IsRejected() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new OutgoingMessage(new byte[] {1}, Map.of("k", "\ud800")),
                "A header value with a lone surrogate must be rejected.");
    }

    @Test
    @DisplayName("지연이 null이면 거부한다")
    void aNullDelayIsRejected() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new OutgoingMessage(new byte[] {1}, Map.of(), nullValue()),
                "A null delay must be rejected.");
    }

    @Test
    @DisplayName("큐 이름이 null이면 거부한다")
    void aNullQueueNameIsRejected() {
        assertThrows(
                IllegalArgumentException.class,
                () -> Validation.queueName(nullValue()),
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
}
