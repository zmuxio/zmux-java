package io.zmux;

/**
 * The secret sources of pipe joins: a pre-shared key (static or deferred), the exporter, or both.
 * Multipath and resume need a source; without one ({@link #builder()}, or no {@code PipeAuth} at all) a
 * session that enables them fails to start with {@link IllegalArgumentException}, before any byte,
 * unless its first pipe is on the secure carrier, whose Establish is then the only source: a key or
 * the exporter here is rejected for such a session, and {@link #builder()}{@code .endToEnd(true).build()} is
 * accepted without effect, so that one configuration serves both kinds of first pipe. A session whose
 * first pipe is not on the secure carrier also needs the proof that it is end to end: {@link
 * Builder#endToEnd(boolean)} when known before the session starts, else {@link ZmuxSession.Security#declareEndToEnd()};
 * neither is a source. What is configured is what is used: a source is never dropped because the
 * peer did not offer it.
 *
 */
public final class PipeAuth {
    private final byte[] psk;
    private final boolean useExporter, deferredPsk, endToEnd;

    private PipeAuth(Builder b) {
        psk = b.psk;
        useExporter = b.exporter;
        deferredPsk = b.deferred;
        endToEnd = b.endToEnd;
        if (deferredPsk && psk != null) throw new IllegalArgumentException("deferredPsk with a PSK");
    }

    public static Builder builder() { return new Builder(); }
    public boolean isConfigured() { return psk != null || useExporter || deferredPsk; }
    public byte[] psk() { return psk == null ? null : psk.clone(); }
    public boolean useExporter() { return useExporter; }
    public boolean deferredPsk() { return deferredPsk; }
    public boolean endToEnd() { return endToEnd; }

    /** Builds an immutable Join authentication configuration. */
    public static final class Builder {
        private byte[] psk;
        private boolean exporter, deferred, endToEnd;

        private Builder() {}

        /** A static Join key, mutually exclusive with deferredPsk. */
        public Builder psk(byte[] key) {
            if (key.length < 16) throw new IllegalArgumentException("PSK shorter than 16 bytes");
            psk = key.clone();
            return this;
        }

        /** Supply the key after establishment via {@link ZmuxSession.Security#setJoinSecret}. */
        public Builder deferredPsk(boolean enabled) { deferred = enabled; return this; }
        /** Include the exporter of the innermost end-to-end handshake. */
        public Builder exporter(boolean enabled) { exporter = enabled; return this; }
        /** Declare that pipe zero is end to end. */
        public Builder endToEnd(boolean enabled) { endToEnd = enabled; return this; }
        public PipeAuth build() { return new PipeAuth(this); }
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof PipeAuth a && (psk == null ? a.psk == null : a.psk != null && java.security.MessageDigest.isEqual(psk, a.psk))
                && useExporter == a.useExporter && deferredPsk == a.deferredPsk && endToEnd == a.endToEnd;
    }

    @Override
    public int hashCode() { return java.util.Objects.hash(psk != null, useExporter, deferredPsk, endToEnd); }

    /** The key never appears in a string. */
    @Override
    public String toString() {
        return "PipeAuth[psk=" + (psk == null ? "none" : "set") + ", useExporter=" + useExporter + ", deferredPsk=" + deferredPsk + ", endToEnd=" + endToEnd + "]";
    }
}
