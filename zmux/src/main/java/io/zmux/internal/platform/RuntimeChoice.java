package io.zmux.internal.platform;

import io.zmux.LogSink;
import io.zmux.ZmuxRuntime;

/**
 * The choices of {@link ZmuxRuntime#install}, read once by each subsystem when it starts: {@link ZmuxThreads},
 * {@link ZmuxCrypto} and {@link Logs}. The first read freezes them, so an install that comes too late fails instead of
 * applying to part of the process.
 */
public final class RuntimeChoice {
    /** The installed choices; a null field is the default. */
    public record Choices(ZmuxRuntime.Threads threads, ZmuxRuntime.Crypto crypto, LogSink log) {}

    private static final RuntimeChoice STATE = new RuntimeChoice();
    private Choices installed;
    private boolean frozen;

    private RuntimeChoice() {}

    /** Records the process's choices; see {@link ZmuxRuntime#install}. */
    public static void install(ZmuxRuntime.Threads threads, ZmuxRuntime.Crypto crypto, LogSink log) {
        synchronized (STATE) {
            if (STATE.installed != null) throw new IllegalStateException("a ZmuxRuntime is already installed");
            if (STATE.frozen) throw new IllegalStateException("zmux already chose its runtime; install it before first use");
            STATE.installed = new Choices(threads, crypto, log);
        }
    }

    /** The installed choices (all null without an install); from now on install is refused. */
    static Choices freeze() {
        synchronized (STATE) {
            STATE.frozen = true;
            return STATE.installed != null ? STATE.installed : new Choices(null, null, null);
        }
    }
}
