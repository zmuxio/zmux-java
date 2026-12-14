package io.zmux.internal.util;

import java.util.Collections;
import java.util.List;
import java.util.stream.Collector;
import java.util.stream.Collectors;

/** {@code Stream.toList()} of JDK 16 (Android API 34) as a collector: an unmodifiable list that admits nulls. */
public final class Lists {
    private Lists() {}

    public static <T> Collector<T, ?, List<T>> toList() {
        return Collectors.collectingAndThen(Collectors.toList(), Collections::unmodifiableList);
    }
}
