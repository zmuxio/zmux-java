package io.zmux.seal;

import io.zmux.internal.wire.VarInt;
import java.io.Serial;
import java.util.Objects;

/** A {@link Gate#commit} refusal that sends an application close when the client already has the session parameters. */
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
