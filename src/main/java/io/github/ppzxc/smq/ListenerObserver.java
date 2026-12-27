package io.github.ppzxc.smq;

import java.util.List;

public interface ListenerObserver {

    default void onOutcomes(final Outcomes outcomes) {}

    default void onError(final String queue, final List<MessageId> messages, final Throwable error) {}

    static ListenerObserver logging() {
        return new ListenerObserver() {
            @Override
            public void onError(final String queue, final List<MessageId> messages, final Throwable error) {
                QueueListener.LOG.log(
                        System.Logger.Level.WARNING,
                        "listener failure, queue=" + queue + ", messages="
                                + messages.stream().map(MessageId::value).toList(),
                        error);
            }
        };
    }

    static ListenerObserver ignoring() {
        return new ListenerObserver() {};
    }
}
