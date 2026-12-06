package io.github.ppzxc.smq;

public interface ListenerObserver {

    default void onOutcomes(final Outcomes outcomes) {}

    default void onError(final Throwable error) {}

    static ListenerObserver ignoring() {
        return new ListenerObserver() {};
    }
}
