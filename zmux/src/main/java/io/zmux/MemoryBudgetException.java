package io.zmux;

/** The memory budget cannot fund a new stream now (tryOpenStream); a waiting open waits for its next release. */
public final class MemoryBudgetException extends StreamException {
    public MemoryBudgetException() {
        super("memory budget exhausted", -1);
    }
}
