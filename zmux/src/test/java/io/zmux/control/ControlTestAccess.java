package io.zmux.control;

/** Synchronization points for controller scenarios. */
public final class ControlTestAccess {
    private ControlTestAccess() {}

    public static java.util.concurrent.CompletableFuture<SessionControl.Snapshot> changed(
            SessionControl control, SessionControl.Snapshot snapshot) {
        return control.awaitSnapshotChange(snapshot);
    }

    /** Holds a controller owner while testing cleanup limits. */
    public static final class Blocker {
        private final SessionController.Owner owner;
        public Blocker(SessionController controller) { owner = controller.new Owner(); }
        public SessionControl.Blocking blocked(int size) throws Exception {
            var admission = owner.acquire(null, false, size, true, () -> 0L, io.zmux.internal.core.Time.NEVER);
            try (var lease = admission.lease()) {
                return lease == null ? admission.blocked() : null;
            }
        }
        public void withdraw() { owner.withdraw(); }
    }
}
