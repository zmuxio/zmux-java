package io.zmux.internal;

import io.zmux.JoinHint;
import io.zmux.TestAddr;
import io.zmux.ZmuxListener;
import io.zmux.carrier.*;
import io.zmux.internal.spi.AdapterPorts.ReleasingHalf;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.UnaryOperator;

/** A connected memory pipe whose first write can be staged before listener admission. */
public final class MemoryBootstrap implements PipeWriter, ReleasingHalf {
    public MemoryBootstrap() {}
    private final PipeIo[] pair = MemoryPipe.pair(Framing.BYTE_STREAM);
    public final CompletableFuture<Void> firstRecord = new CompletableFuture<>();

    public PipeIo client() { return pair[0].withHalves(pair[0].reader(), this); }

    public void admit(ZmuxListener listener) {
        admit(listener, UnaryOperator.identity());
    }

    public void admit(ZmuxListener listener, UnaryOperator<PipeIo> observe) {
        listener.adapter().handle(observe.apply(pair[1]), JoinHint.inBand(TestAddr.peer("bootstrap")));
    }

    @Override public void write(OutboundBatch batch, Completion done) {
        pair[0].writer().write(batch, done);
        firstRecord.complete(null);
    }

    @Override public void close() { pair[0].writer().close(); }
    @Override public void abort(Throwable cause) { pair[0].writer().abort(cause); }
    @Override public CompletionStage<Void> released() { return ((ReleasingHalf) pair[0].writer()).released(); }
}
