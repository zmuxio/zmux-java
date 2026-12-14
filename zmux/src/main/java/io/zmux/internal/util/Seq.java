package io.zmux.internal.util;

import java.util.Collection;
import java.util.List;
import java.util.ListIterator;
import java.util.function.Function;
import java.util.function.ToIntFunction;

/**
 * Ends of an ordered list, for what JDK 21 adds as {@code getFirst}, {@code getLast}, {@code removeFirst},
 * {@code removeLast} and {@code addFirst} (Android API 35 and 34); an empty list fails as the index form always did.
 */
public final class Seq {
    private static final int HEAD = 0;

    private Seq() {}

    public static <T> T first(List<T> list) {
        return list.get(HEAD);
    }

    /**
     * What {@code read} takes from the first element, without handing the element itself to the caller; for
     * elements that own a resource and are read in place.
     */
    public static <T, R> R first(List<T> list, Function<? super T, ? extends R> read) {
        return read.apply(list.get(HEAD));
    }

    /** As {@link #first(List, Function)} for an int. */
    public static <T> int firstInt(List<T> list, ToIntFunction<? super T> read) {
        return read.applyAsInt(list.get(HEAD));
    }

    /** The first element in iteration order of an ordered set; an empty one fails with {@code NoSuchElementException}. */
    public static <T> T first(Collection<T> ordered) {
        return ordered.iterator().next();
    }

    public static <T> T last(List<T> list) {
        return list.listIterator(list.size()).previous();
    }

    public static <T> T removeFirst(List<T> list) {
        return list.remove(HEAD);
    }

    public static <T> T removeLast(List<T> list) {
        ListIterator<T> tail = list.listIterator(list.size());
        T value = tail.previous();
        tail.remove();
        return value;
    }

    public static <T> void addFirst(List<T> list, T value) {
        list.add(HEAD, value);
    }
}
