package io.github.ppzxc.smq.storage;

import io.github.ppzxc.smq.Message;
import io.github.ppzxc.smq.MessageId;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Objects;

public final class NewMessageAccess {

    private NewMessageAccess() {}

    public static void requireReadable(final NewMessage message) {
        Objects.requireNonNull(message.payload, "payload");
        Objects.requireNonNull(message.headers, "headers");
    }

    public static Message toMessage(
            final NewMessage message, final MessageId id, final int deliveryCount, final Instant publishedAt) {
        return new Message(
                id,
                Objects.requireNonNull(message.payload, "payload"),
                Objects.requireNonNull(message.headers, "headers"),
                deliveryCount,
                publishedAt);
    }

    public static void bindPayload(final NewMessage message, final PreparedStatement statement, final int index)
            throws SQLException {
        statement.setBytes(index, Objects.requireNonNull(message.payload, "payload"));
    }
}
