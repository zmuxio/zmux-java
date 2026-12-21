package io.zmux;

import io.zmux.internal.platform.Platform;
import io.zmux.internal.platform.RuntimeChoice;
import java.util.Objects;

/**
 * The process-wide choices zmux makes once: the threads it starts, the implementation of the cryptography Seal and
 * Join need, and the default log sink. Without {@link #install}, each is picked when zmux first needs it: virtual
 * threads where the runtime has them (a JVM) and daemon platform threads otherwise (Android); the JDK's cryptography
 * where it provides ML-KEM-768, ML-DSA-44, X25519 and ChaCha20-Poly1305 (JDK 25), and BouncyCastle
 * ({@code org.bouncycastle:bcprov-jdk18on}) when it is on the class path otherwise.
 *
 * <p>{@link #install} is the one way to override them: once per process, before zmux starts any thread, opens a
 * session or runs a handshake. zmux reads no system property and loads no service for these choices.
 *
 * <p>The core and shaping artifacts support Android from API 26. Their Java 21 class files
 * are consumed by the Android dex compiler and their shrinker rules ship inside the jars.
 * Add BouncyCastle to use authenticated joins or the secure carrier on Android. TLS ALPN
 * requires API 29 and the TLS exporter requires API 31.
 * The default logger uses {@code java.util.logging}, which Android forwards to logcat.
 * To send messages directly to Android logging, install a sink before opening any session.
 * <pre>{@code
 * ZmuxRuntime.install(ZmuxRuntime.builder()
 *         .log((level, message, error) ->
 *                 android.util.Log.println(switch (level) {
 *                     case DEBUG -> android.util.Log.DEBUG;
 *                     case INFO -> android.util.Log.INFO;
 *                     case WARNING -> android.util.Log.WARN;
 *                     case ERROR -> android.util.Log.ERROR;
 *                 }, "zmux", error == null ? message : message + "\n"
 *                         + android.util.Log.getStackTraceString(error)))
 *         .build());
 * }</pre>
 */
public final class ZmuxRuntime {
    /** The threads zmux starts for its own blocking work and callbacks. */
    public enum Threads {
        /** One virtual thread per task: the JVM default. Not available on Android. */
        VIRTUAL,
        /**
         * Daemon platform threads: one per long-lived blocking task (a pipe's reader or writer, an accept loop), and
         * a bounded shared pool for short callbacks. Their number follows the pipes and listeners, not the streams.
         * The Android default.
         */
        PLATFORM
    }

    /** The implementation of ML-KEM-768, ML-DSA-44, X25519 and ChaCha20-Poly1305. */
    public enum Crypto {
        /** The JDK's own providers (JDK 25 or newer). */
        JDK,
        /** BouncyCastle's lightweight API, from {@code org.bouncycastle:bcprov-jdk18on} on the class path. */
        BOUNCY_CASTLE
    }

    private final Threads threads;
    private final Crypto crypto;
    private final LogSink log;

    private ZmuxRuntime(Builder b) {
        this.threads = b.threads;
        this.crypto = b.crypto;
        this.log = b.log;
    }

    /** A builder whose unset choices are the defaults. */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Makes these choices the process's.
     *
     * @throws IllegalStateException when a runtime was installed before, or zmux already made its choices
     * @throws IllegalArgumentException when a choice is not available here (virtual threads on Android)
     */
    public static void install(ZmuxRuntime runtime) {
        Objects.requireNonNull(runtime, "runtime");
        if (runtime.threads == Threads.VIRTUAL && !Platform.VIRTUAL_THREADS) {
            throw new IllegalArgumentException("virtual threads are not available on this runtime");
        }
        RuntimeChoice.install(runtime.threads, runtime.crypto, runtime.log);
    }

    /** Builds a {@link ZmuxRuntime}; every choice is optional. */
    public static final class Builder {
        private Threads threads;
        private Crypto crypto;
        private LogSink log;

        private Builder() {}

        /** The threads zmux starts. */
        public Builder threads(Threads t) {
            threads = Objects.requireNonNull(t, "threads");
            return this;
        }

        /** The cryptography implementation. */
        public Builder crypto(Crypto c) {
            crypto = Objects.requireNonNull(c, "crypto");
            return this;
        }

        /** The sink of log lines that no session or listener logger receives. */
        public Builder log(LogSink sink) {
            log = Objects.requireNonNull(sink, "log");
            return this;
        }

        public ZmuxRuntime build() {
            return new ZmuxRuntime(this);
        }
    }
}
