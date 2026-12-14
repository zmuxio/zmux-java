package io.zmux.internal.core;

/** Both a local hold and a carrier refusal stop dispatch. Only the latter raises the placement cost. */
public enum WriteReadiness {
    READY, HELD, REFUSED;

    public WriteReadiness whileHeld(boolean held) {
        return this == READY && held ? HELD : this;
    }
}
