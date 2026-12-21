package io.zmux.internal.spi;

import io.zmux.Admission;
import io.zmux.InboundTransform;
import io.zmux.JoinHint;
import io.zmux.RecordMode;
import io.zmux.carrier.PipeIo;

/**
 * The listener's side of one inbound transform that runs its own handshake: through it the transform says what it
 * established and carries the session's parameters, while the listener alone owns the carrier's phases, deadlines,
 * parameters and refusal. A transform that needs none of it ignores it.
 *
 * <p>Called from the transform's one thread, until its stage completes; afterwards the calls change nothing.
 */
public interface SetupControl {
    /** No listener behind the transform: nothing is offered and nobody objects. */
    SetupControl NONE = new SetupControl() {
        @Override public void beginHandshake() {}
        @Override public void existing() {}
        @Override public byte[] offer(RecordMode mode, Object layer, int room) { return new byte[0]; }
        @Override public void delivered() {}
        @Override public boolean authenticated(PipeIo inner) { return false; }
        @Override public boolean commit(Runnable interrupt) { return true; }
        @Override public void committed(Object peer) {}
    };

    /** The carrier begins a handshake of the transform: the listener's handshake timeout, from the arrival, bounds it. */
    void beginHandshake();

    /** The carrier is a join's or a lane's: it starts no session and gets no parameters. */
    void existing();

    /**
     * The whole parameters record for a handshake message, in the framing of the session the handshake would start
     * (without its Size on messages and for Sealed records); empty when none goes out now or it is longer than room,
     * and the session then writes its parameters itself. At most once.
     *
     * @param layer what the handshake has read of the client, for the host's choice
     * @throws RuntimeException when the host's choice failed or is invalid: the handshake must not answer
     */
    byte[] offer(RecordMode mode, Object layer, int room);

    /** The message holding the offered record was written whole: the parameters are the session's. */
    void delivered();

    /**
     * The client is authenticated: a refusal from now on is told on inner, the pipe input a session would use. True when
     * the listener took inner over, and closes it unless the transform returns it.
     */
    boolean authenticated(PipeIo inner);

    /**
     * The host is about to commit the client: from here no deadline ends the carrier, and only the result of the
     * transform's stage tells whether the host took the client. The stage is therefore not cancelled any more: when the
     * listener gives the carrier up, it runs interrupt, once, and still waits for that result. False when it gave the
     * carrier up already, and the transform then commits nothing.
     */
    boolean commit(Runnable interrupt);

    /** The host committed the client as peer. Returns at once, on an interrupted thread too. */
    void committed(Object peer);

    /** How {@link InboundTransform.Context} carries a control. */
    interface Access {
        InboundTransform.Context context(JoinHint hint, Object admitted, Admission.Deadline deadline, SetupControl control);

        SetupControl control(InboundTransform.Context context);
    }

    /** The one implementation, installed by {@link InboundTransform.Context}. */
    final class Installed {
        private static volatile Access access;

        private Installed() {}

        private static Access get() {
            if (access == null) {
                try {
                    Class.forName(InboundTransform.Context.class.getName(), true, InboundTransform.Context.class.getClassLoader());
                } catch (ClassNotFoundException impossible) {
                    throw new IllegalStateException(impossible);
                }
            }
            return access;
        }
    }

    static void access(Access a) { Installed.access = a; }

    /** A transform's context behind which control stands. */
    static InboundTransform.Context context(JoinHint hint, Object admitted, Admission.Deadline deadline, SetupControl control) {
        return Installed.get().context(hint, admitted, deadline, control);
    }

    /** The control behind a transform's context. */
    static SetupControl of(InboundTransform.Context context) { return Installed.get().control(context); }
}
