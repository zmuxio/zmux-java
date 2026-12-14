package io.zmux.testing;

import io.zmux.ZmuxRuntime;
import org.junit.platform.launcher.LauncherSession;
import org.junit.platform.launcher.LauncherSessionListener;

/**
 * Under the android-paths profile ({@code mvn -Pandroid-paths test}), installs the choices zmux makes on Android,
 * platform threads and BouncyCastle, before any test runs; otherwise does nothing. The profile sets the test property
 * this reads; zmux itself reads none.
 */
public final class AndroidPaths implements LauncherSessionListener {
    /** The test property the profile sets. */
    public static final String PROPERTY = "zmux.test.runtime";

    /** Whether this run takes the Android paths. */
    public static boolean active() {
        return "android".equals(System.getProperty(PROPERTY));
    }

    @Override public void launcherSessionOpened(LauncherSession session) {
        if (active()) {
            ZmuxRuntime.install(ZmuxRuntime.builder()
                    .threads(ZmuxRuntime.Threads.PLATFORM)
                    .crypto(ZmuxRuntime.Crypto.BOUNCY_CASTLE)
                    .build());
        }
    }
}
