package io.github.ppzxc.smq;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import org.jspecify.annotations.Nullable;

public final class TypeCasts {

    private TypeCasts() {}

    public static <T> T requireType(final @Nullable Object value, final Class<T> type) {
        if (value == null) {
            throw new IllegalArgumentException("Expected " + type.getName() + " but got null");
        }
        if (!type.isInstance(value)) {
            throw new IllegalArgumentException("Expected " + type.getName() + " but got "
                    + value.getClass().getName());
        }
        return type.cast(value);
    }

    public static <T> T proxyOf(final Class<T> type, final InvocationHandler handler) {
        return requireType(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler), type);
    }
}
