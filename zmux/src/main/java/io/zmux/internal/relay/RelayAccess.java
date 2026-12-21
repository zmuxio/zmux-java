package io.zmux.internal.relay;

import io.zmux.ConnectionInfo;
import io.zmux.DatagramDroppedException;
import io.zmux.DatagramSendOptions;
import io.zmux.SessionError;
import io.zmux.ZmuxFuture;
import io.zmux.ZmuxSession;
import io.zmux.ZmuxStream;
import io.zmux.internal.core.Stream;
import io.zmux.internal.loop.RecvLane;
import io.zmux.internal.loop.SendLane;
import io.zmux.internal.loop.SessionRuntime;
import java.util.concurrent.CompletableFuture;

/** Module-private access to the existing stream claims and lane owners. */
public interface RelayAccess {
    /** Existing stream owners captured at relay setup. */
    record Endpoint(ZmuxSession session, SessionRuntime driver, Stream stream, RecvLane in, SendLane out) {
        public ConnectionInfo sessionInfo() { return session.info(); }
        public SessionError sessionError() { return session.error().orElse(null); }
    }

    Endpoint endpoint(ZmuxStream s);
    void claimIo(ZmuxStream s);
    void unclaimIo(ZmuxStream s);
    CompletableFuture<Void> release(ZmuxStream s);
    java.io.IOException outcome(Object result, long bytes);
    java.io.IOException io(io.zmux.internal.core.CoreException failure);
    SessionError session(io.zmux.internal.core.SessionError error);
    DatagramDroppedException.Reason drop(io.zmux.internal.core.CoreException.DatagramDrop reason);
    ZmuxFuture<io.zmux.internal.core.Session.DatagramAdmission> sendDatagramAsync(ZmuxStream s, long context, byte[] payload,
                                                   DatagramSendOptions options, io.zmux.internal.buffer.CarrierCharge charge);
    ZmuxFuture<io.zmux.internal.core.Session.DatagramAdmission> sendDatagramGroupAsync(ZmuxStream s, long context,
                                                        io.zmux.internal.core.StreamRecv.Chunk[] payloads, int largest,
                                                        long bytes, io.zmux.internal.core.Session.DatagramOptions options, long at, io.zmux.internal.core.Session.DatagramMode mode,
                                                        io.zmux.internal.buffer.CarrierCharge[] charges, java.util.function.BooleanSupplier active);
}
