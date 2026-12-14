package io.zmux.internal.loop;

import io.zmux.internal.core.CoreConfig;
import io.zmux.internal.core.Session;
import java.util.ArrayDeque;

/** Owner mailbox advanced explicitly by a test, with no carrier or wall clock. */
public final class ControlledSession extends SessionHost {
    private final ArrayDeque<Runnable> tasks = new ArrayDeque<>();
    public final Session core;
    public final SessionRuntime owner;

    public ControlledSession(CoreConfig config) {
        super(0);
        core = new Session(config, 0);
        owner = new SessionRuntime(this, core, DriverHooks.NONE);
    }

    @Override public boolean inLoop() { return true; }
    @Override public boolean tryExecute(Runnable task) { return tasks.add(task); }
    @Override protected void requestRoundEnd() {}
    @Override protected void wakeAt(long deadline) {}
    @Override protected long timerNow() { return 0; }

    public int pending() { return tasks.size(); }
    public void runPending() { while (!tasks.isEmpty()) tasks.remove().run(); }
}
