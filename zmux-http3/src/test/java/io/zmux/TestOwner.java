package io.zmux;

/** Owner of a single-loop adapter fixture. */
public final class TestOwner {
    private TestOwner() {}
    public static io.zmux.internal.loop.SessionHost next(EventLoops loops) { return loops.next(); }
}
