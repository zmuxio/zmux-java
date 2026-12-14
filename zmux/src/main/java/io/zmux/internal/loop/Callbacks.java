package io.zmux.internal.loop;

import io.zmux.internal.platform.ZmuxThreads;
import java.util.concurrent.Executor;

/** The executor that completes futures and runs callbacks, never a loop thread. */
final class Callbacks {
    static final Executor EXECUTOR = ZmuxThreads.executor("zmux-callback");

    private Callbacks() {}
}
