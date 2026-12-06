package io.github.ppzxc.smq;

@FunctionalInterface
public interface MessageHandler {

    void handle(Message message);
}
