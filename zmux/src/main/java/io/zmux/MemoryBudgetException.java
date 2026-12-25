package io.zmux;

/** The memory budget cannot fund a new stream or a joining pipe now; a waiting open waits for its next release. */
public final class MemoryBudgetException extends StreamException {
    public MemoryBudgetException() {
        super("memory budget exhausted", -1);
    }
}
