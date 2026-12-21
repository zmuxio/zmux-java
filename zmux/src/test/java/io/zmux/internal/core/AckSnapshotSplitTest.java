package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.wire.Frame;
import io.zmux.internal.wire.FrameDecoder;
import io.zmux.internal.wire.FrameEncoder;
import io.zmux.internal.wire.FrameKind;
import io.zmux.internal.wire.TransportParams;
import io.zmux.internal.wire.VarInt;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** A complete snapshot larger than one write batch is reported in full, over successive batches. */
@Timeout(20)
class AckSnapshotSplitTest {
    private static final CarrierInfo IO = new CarrierInfo(Framing.BYTES, false, false, false, true);
    private static final int BATCH = 512;

    private final ByteBuffer wire = ByteBuffer.allocate(65_537);
    private Session s;
    private Pipe boot;
    private long now;

    private void deliver(Pipe pipe, java.util.function.Consumer<ByteBuffer> record) {
        wire.clear().position(2);
        record.accept(wire);
        int end = wire.position();
        int payload = end - 2;
        int start = 2 - VarInt.length(payload);
        wire.position(start);
        VarInt.put(wire, payload);
        wire.limit(end).position(start);
        assertEquals(end - start, s.receive(pipe.id, 0, new ReadBuf(wire, null), wire, start, end, now));
        assertNull(s.error());
    }

    /** Positions reported by one batch, by pipe; the number of PIPE_ACK frames it held is counted in frames. */
    private int drain(TreeMap<Long, Long> reported) throws Exception {
        var batch = new Batch();
        int frames = 0;
        if (s.pollTransmit(boot.id, 0, batch, BATCH, now)) {
            var buf = ByteBuffer.wrap(BatchFixture.flat(batch));
            var decoder = new FrameDecoder();
            decoder.ackTime(true);
            var frame = new Frame();
            while (buf.hasRemaining()) {
                int start = buf.position();
                int n = (int) VarInt.get(buf, start, buf.limit());
                int pos = start + VarInt.lengthOf(buf.get(start));
                int end = pos + n;
                while (pos < end) {
                    pos += decoder.decode(buf, pos, end, frame);
                    if (frame.kind != FrameKind.PIPE_ACK) continue;
                    frames++;
                    var entries = frame.entries(new Frame.AckEntries());
                    while (entries.next()) reported.merge(entries.pipeId, entries.position, Math::max);
                }
                buf.position(end);
            }
            s.writeDone(batch, null, now);
        }
        batch.release();
        return frames;
    }

    @Test void aSnapshotBeyondOneBatchContinuesInTheNextBatches() throws Exception {
        var config = CoreConfig.builder().stagedUni(false).keepAlive(CoreConfig.OFF).psk(new byte[32])
                .declaredEndToEnd(true).probeInterval(CoreConfig.OFF);
        var tp = config.local();
        tp.maxIdleTimeoutMillis = 0;
        tp.maxLanes = 1;
        tp.present |= TransportParams.MULTIPATH | TransportParams.SESSION_CRYPTO;
        tp.secretFlags = TransportParams.SECRET_PSK;
        tp.sessionCrypto = io.zmux.internal.join.SessionCrypto.supported();
        s = new Session(config.build(), 0);
        s.attachBootstrap(IO, IO);
        boot = s.pipes().get(0);
        Poke.set(s, "paramsWritten", true);
        s.processPeerParams(tp.copy());
        Poke.set(boot.in().first().rx, "recs", 1L);
        Poke.set(boot.in().first().rx, "expectTp", false);

        List<Pipe> pipes = new ArrayList<>();
        for (long id = 1; id <= 400; id++) {
            var pipe = new Pipe(id, new Pipe.InDir(new Pipe.InLane(0, false, false)), new Pipe.OutDir(IO), null, null);
            Poke.set(pipe.in().first().rx, "recs", 1L);
            s.pipes().add(pipe);
            pipes.add(pipe);
        }
        now = 10 * Time.MILLISECOND;
        for (Pipe pipe : pipes) deliver(pipe, out -> out.put(new byte[3]));
        deliver(boot, FrameEncoder::pipePing);

        var reported = new TreeMap<Long, Long>();
        int batches = 0, frames = 0;
        for (int i = 0; i < 64; i++) {
            int n = drain(reported);
            if (n == 0) break;
            batches++;
            frames += n;
        }
        assertTrue(batches > 1, "the snapshot fits one batch: " + batches);
        assertTrue(frames >= batches);
        assertEquals(pipes.size() + 1, reported.size());
        for (Pipe pipe : pipes) assertEquals(pipe.in().first().rx.pos(), reported.get(pipe.id));
        assertEquals(boot.in().first().rx.pos(), reported.get(0L));
    }
}
