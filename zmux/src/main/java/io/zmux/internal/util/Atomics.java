package io.zmux.internal.util;

import java.util.concurrent.atomic.AtomicReference;

/** {@code AtomicReference.compareAndExchange} of JDK 9 (Android API 33) for the one form zmux uses: set if unset. */
public final class Atomics {
    private Atomics() {}

    /** Sets ref to value if it holds null: null when it did, otherwise the value it holds. */
    public static <T> T setIfNull(AtomicReference<T> ref, T value) {
        while (true) {
            if (ref.compareAndSet(null, value)) return null;
            T current = ref.get();
            if (current != null) return current;
        }
    }
}
