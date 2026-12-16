package io.github.ppzxc.smq;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class SmqExceptionTest {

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
}
