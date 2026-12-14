package io.zmux.internal.platform.jvm;

/** {@link Thread#onSpinWait}, which older Android lacks: loaded only on a JVM. */
public final class JvmSpin {
    private JvmSpin() {}

    public static void onSpinWait() {
        Thread.onSpinWait();
    }
}
