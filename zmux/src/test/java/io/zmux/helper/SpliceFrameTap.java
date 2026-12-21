package io.zmux.helper;

import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeWriter;
import io.zmux.internal.spi.AdapterPorts;
import io.zmux.internal.wire.Frame;
import io.zmux.internal.wire.FrameDecoder;
import io.zmux.internal.wire.FrameKind;
import io.zmux.internal.wire.VarInt;
import io.zmux.internal.wire.WireException;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;

/**
 * Records the stream frames a session hands to its carrier: the carrier-side view of fixture targets
 * {@code destination} (data, FIN, resets) and {@code source} (STOP_SENDING). A batch counts once its write completed.
 * It reports the wrapped half's release, so that a close does not wait out the linger for a flush it cannot see end.
 */
final class SpliceFrameTap implements PipeWriter, AdapterPorts.ReleasingHalf {
    /** What one stream's frames carried, in carrier order. */
    static final class Seen {
        /** Stream data by wire offset. */
        final TreeMap<Long, byte[]> data = new TreeMap<>();
        final List<Long> resetCodes = new ArrayList<>(), stopCodes = new ArrayList<>();
        FrameKind reset;
        long reliableSize = -1;
        boolean fin;

        /** The contiguous data from wire offset origin on. */
        byte[] from(long origin) {
            var out = new ByteArrayOutputStream();
            long next = origin;
            for (var entry : data.entrySet()) {
                long at = entry.getKey();
                byte[] bytes = entry.getValue();
                if (at > next) break;
                long skip = next - at;
                if (skip >= bytes.length) continue;
                out.write(bytes, (int) skip, bytes.length - (int) skip);
                next = at + bytes.length;
            }
            return out.toByteArray();
        }
    }

    private final PipeWriter delegate;
    private final Map<Long, Seen> streams = new HashMap<>();
    private volatile Boolean ackTime;

    SpliceFrameTap(PipeWriter delegate) { this.delegate = delegate; }

    /** Starts decoding; batches written before, such as the handshake, are not recorded. */
    void arm(boolean timedAcks) { ackTime = timedAcks; }

    /** A copy of the stream's record so far. */
    synchronized Seen stream(long id) {
        Seen live = streams.get(id), copy = new Seen();
        if (live == null) return copy;
        copy.data.putAll(live.data);
        copy.resetCodes.addAll(live.resetCodes);
        copy.stopCodes.addAll(live.stopCodes);
        copy.reset = live.reset;
        copy.reliableSize = live.reliableSize;
        copy.fin = live.fin;
        return copy;
    }

    @Override public void write(OutboundBatch batch, Completion done) {
        Boolean timed = ackTime;
        if (timed == null) {
            delegate.write(batch, done);
            return;
        }
        var flat = flatten(batch);
        var frames = new ArrayList<Consumer<SpliceFrameTap>>();
        try {
            decode(flat, timed, frame -> frames.add(record(flat, frame)));
        } catch (WireException error) {
            done.failed(error);
            return;
        }
        delegate.write(batch, new Completion() {
            @Override public void completed() {
                synchronized (SpliceFrameTap.this) { frames.forEach(f -> f.accept(SpliceFrameTap.this)); }
                done.completed();
            }
            @Override public void progress(int confirmedBytes) { done.progress(confirmedBytes); }
            @Override public void failed(Throwable cause) { done.failed(cause); }
            @Override public void failed(Throwable cause, int confirmedBytes) { done.failed(cause, confirmedBytes); }
            @Override public void failedUnknown(Throwable cause, int provedBytes) { done.failedUnknown(cause, provedBytes); }
        });
    }

    private static Consumer<SpliceFrameTap> record(ByteBuffer flat, Frame frame) {
        long id = frame.streamId;
        return switch (frame.kind) {
            case STREAM -> {
                byte[] bytes = new byte[frame.dataLen];
                flat.get(frame.dataPos, bytes);
                boolean fin = frame.fin;
                long offset = frame.offset;
                yield tap -> {
                    Seen r = tap.streams.computeIfAbsent(id, k -> new Seen());
                    if (bytes.length > 0) r.data.put(offset, bytes);
                    r.fin |= fin;
                };
            }
            case RESET_STREAM, RESET_STREAM_AT -> {
                FrameKind kind = frame.kind;
                long code = frame.code, reliable = kind == FrameKind.RESET_STREAM_AT ? frame.reliableSize : -1;
                yield tap -> {
                    Seen r = tap.streams.computeIfAbsent(id, k -> new Seen());
                    r.reset = kind;
                    r.resetCodes.add(code);
                    r.reliableSize = reliable;
                };
            }
            case STOP_SENDING -> {
                long code = frame.code;
                yield tap -> tap.streams.computeIfAbsent(id, k -> new Seen()).stopCodes.add(code);
            }
            default -> tap -> { };
        };
    }

    static ByteBuffer flatten(OutboundBatch batch) {
        var flat = ByteBuffer.allocate(batch.bytes());
        for (int i = 0; i < batch.segmentCount(); i++) flat.put(batch.segment(i));
        return flat.flip();
    }

    /** Decodes every frame of the batch's records; the frame's data positions index flat. */
    static void decode(ByteBuffer flat, boolean timedAcks, Consumer<Frame> visit) throws WireException {
        var decoder = new FrameDecoder();
        decoder.ackTime(timedAcks);
        for (int pos = 0; pos < flat.limit(); ) {
            int size = Math.toIntExact(VarInt.get(flat, pos, flat.limit()));
            pos += VarInt.lengthOf(flat.get(pos));
            int end = pos + size;
            while (pos < end) {
                var frame = new Frame();
                pos += decoder.decode(flat, pos, end, frame);
                visit.accept(frame);
            }
        }
    }

    @Override public void close() { delegate.close(); }

    @Override public void abort(Throwable cause) { delegate.abort(cause); }

    @Override public java.util.concurrent.CompletionStage<Void> released() { return AdapterPorts.releasedHalf(delegate); }
}
