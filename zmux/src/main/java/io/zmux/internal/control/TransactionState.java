package io.zmux.internal.control;

/** Internal implementation boundary for a manual or controlled capacity change. */
public non-sealed interface TransactionState extends io.zmux.CapacityChange {
    /** Admission to the same transaction implementation used by controller attempts. */
    @FunctionalInterface
    interface Factory {
        io.zmux.CapacityChange begin(io.zmux.ZmuxSession session, io.zmux.ChangeRequest request) throws java.io.IOException;
    }

    /** Installed once at transaction class initialization. */
    final class Holder {
        private Holder() {}
        private static volatile Factory factory;
    }

    static void install(Factory factory) { Holder.factory = factory; }

    static io.zmux.CapacityChange begin(io.zmux.ZmuxSession session, io.zmux.ChangeRequest request) throws java.io.IOException {
        if (Holder.factory == null) try {
            Class.forName("io.zmux.control.Transaction", true, TransactionState.class.getClassLoader());
        } catch (ClassNotFoundException failure) {
            throw new IllegalStateException(failure);
        }
        return Holder.factory.begin(session, request);
    }
}
