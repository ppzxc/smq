package io.github.ppzxc.smq;

import java.util.concurrent.CompletionStage;

@FunctionalInterface
public interface AsyncMessageHandler {

    CompletionStage<?> handle(Message message);
}
