package io.zmux.internal.loop;

import io.zmux.ZmuxConfig;
import io.zmux.internal.core.CoreConfig;

/** A valid configuration selected for a new session, and what the session takes from it. */
public interface SessionPlan {
    /** The host's configuration. */
    ZmuxConfig config();

    /** The core's settings, with fresh random parameters and without a shaping budget. */
    CoreConfig settings();

    /** settings with the session's shaping budget, drawn now: once for a session that starts. */
    CoreConfig funded(CoreConfig settings);

    DriverHooks hooks();

    /** A selection the listener cannot use: not a failure of the callback that made it. */
    final class Invalid extends Exception {
        @java.io.Serial private static final long serialVersionUID = 1L;

        public Invalid(String message, Throwable cause) { super(message, cause); }
    }
}
