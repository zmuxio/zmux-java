package io.zmux.seal;

import io.zmux.internal.wire.VarInt;
import java.io.Serial;
import java.util.Objects;

/**
 * A host's refusal of a new session, from {@link Gate#commit} or {@link io.zmux.ListenerConfig#sessionConfig()}: the
 * client gets an application close with the code and reason. Session parameters that were not sent yet go first and
 * take nothing from the memory budget. Only a cancelled setup or a carrier that cannot take the parameters keeps the
 * refusal from the client.
 */
public final class RefusalException extends Exception {
    @Serial
    private static final long serialVersionUID = 1L;
    private final long code;

    public RefusalException(long code, String reason) {
        super(Objects.requireNonNull(reason));
        if (code < 0 || code > VarInt.MAX) throw new IllegalArgumentException("invalid application error code");
        this.code = code;
    }

    public long code() { return code; }

    public String reason() { return getMessage(); }
}
