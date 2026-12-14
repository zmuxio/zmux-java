package io.zmux.internal.platform;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import javax.net.ssl.ExtendedSSLSession;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;

/**
 * The TLS keying material exporter of RFC 5705 / 8446 7.5, which neither the bytecode level nor Android's API 26
 * names: {@code ExtendedSSLSession.exportKeyingMaterialData} on the JDK (25), {@code
 * android.net.ssl.SSLEngines.exportKeyingMaterial} on Android (API 31). Each is looked up once, by name, as a
 * method handle; where neither exists a TLS carrier has no exporter.
 */
public final class Tls {
    private static final MethodHandle JDK = find(true);
    private static final MethodHandle ANDROID = JDK != null ? null : find(false);

    private Tls() {}

    private static MethodHandle find(boolean jdk) {
        MethodType type = MethodType.methodType(byte[].class, String.class, byte[].class, int.class);
        try {
            if (jdk) return MethodHandles.publicLookup().findVirtual(ExtendedSSLSession.class, "exportKeyingMaterialData", type);
            Class<?> engines = Class.forName("android.net.ssl.SSLEngines");
            return MethodHandles.publicLookup().findStatic(engines, "exportKeyingMaterial", type.insertParameterTypes(0, SSLEngine.class));
        } catch (ReflectiveOperationException | LinkageError absent) {
            return null;
        }
    }

    /** Whether TLS carriers have an exporter here. */
    public static boolean exporter() {
        return JDK != null || ANDROID != null;
    }

    /** The exported secret, or null when the session cannot export (not TLS 1.3, or no exporter here). */
    public static byte[] export(SSLEngine engine, String label, byte[] context, int length) {
        try {
            if (JDK != null) {
                return engine.getSession() instanceof ExtendedSSLSession s ? (byte[]) JDK.invokeExact(s, label, context, length) : null;
            }
            return ANDROID == null ? null : (byte[]) ANDROID.invokeExact(engine, label, context, length);
        } catch (SSLException | UnsupportedOperationException | IllegalArgumentException | IllegalStateException e) {
            return null;
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable impossible) {
            throw new IllegalStateException(impossible); // both declare SSLException only
        }
    }
}
