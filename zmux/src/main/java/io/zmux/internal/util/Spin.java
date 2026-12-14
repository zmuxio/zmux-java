package io.zmux.internal.util;

import io.zmux.internal.platform.Platform;
import io.zmux.internal.platform.jvm.JvmSpin;

/** {@code Thread.onSpinWait} where the runtime has it (Android only from API 33); elsewhere no hint. */
public final class Spin {
    private static final boolean HINT = !Platform.ANDROID;

    private Spin() {}

    public static void onSpinWait() {
        if (HINT) JvmSpin.onSpinWait();
    }
}
