package io.zmux.internal.control;

import io.zmux.internal.spi.Spi;

/** Holds io.zmux's implementation of {@link SessionAccess}; the package is exported to no module. */
public final class Sessions {
    private static volatile SessionAccess access;

    private Sessions() {}

    /** Installs the implementation, before the one of {@link Spi}. */
    public static void install(SessionAccess a) { access = a; }

    public static SessionAccess access() {
        // Initialises the classes that install both.
        if (access == null) Spi.access();
        return access;
    }
}
