package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.wire.Frame;
import io.zmux.internal.wire.FrameDecoder;
import io.zmux.internal.wire.TransportParams;
import io.zmux.internal.wire.VarInt;
import io.zmux.internal.wire.WireException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Two deterministic parameter flights followed by owner-driven multipath actions. */
final class HeldFixture {
    private HeldFixture() {}

    static Session session(boolean resume, long standbyProbe) throws Exception {
        return pair(resume, standbyProbe)[1];
    }

    static Session[] pair(boolean resume, long standbyProbe) throws Exception {
        var ends = CounterSemanticsTest.establishedPair(cfg -> {
            cfg.standbyProbe(standbyProbe).probeJitter(0).probation(0).epochs(CoreConfig.Epochs.MANUAL).datagrams(true);
            var tp = cfg.local();
            tp.present |= TransportParams.PIPE_HOLD | TransportParams.DATAGRAM;
            tp.maxDatagramFrameSize = 1200;
            if (resume) {
                cfg.resume(30 * Time.SECOND);
                tp.present |= TransportParams.RESUME;
                tp.resumeGraceMillis = 30_000;
                tp.locator = new byte[] {1};
            }
        });
        assertTrue(ends[1].features().pipeHold());
        assertEquals(resume, ends[1].features().resume());
        return ends;
    }

    /** Returns the frames that actually left the named pipe at the current clock instant. */
    static List<Map<String, Object>> drain(Session session, long pipe) throws WireException {
        return transfer(session, pipe, null);
    }

    /** Drains one exit and, when present, delivers exactly those bytes to the peer on that attachment. */
    static List<Map<String, Object>> transfer(Session session, long pipe, Session peer) throws WireException {
        var frames = new ArrayList<Map<String, Object>>();
        var decoder = new FrameDecoder();
        decoder.ackTime(session.features().ackTime());
        var batch = new Batch();
        while (session.pollTransmit(pipe, 0, batch, Session.DEFAULT_BATCH, session.now())) {
            var data = ByteBuffer.wrap(BatchFixture.flat(batch));
            while (data.hasRemaining()) {
                int at = data.position();
                int header = VarInt.lengthOf(data.get(at));
                int end = at + header + Math.toIntExact(VarInt.get(data, at, data.limit()));
                data.position(at + header);
                while (data.position() < end) {
                    var frame = new Frame();
                    int used = decoder.decode(data, data.position(), end, frame);
                    frames.add(TraceFrames.frameObj(frame));
                    data.position(data.position() + used);
                }
            }
            session.writeDone(batch, null, session.now());
            if (peer != null) {
                data.rewind();
                var buffer = new ReadBuf(data, null);
                try {
                    assertEquals(data.limit(), peer.receive(pipe, 0, buffer, data, 0, data.limit(), peer.now()));
                } finally {
                    buffer.unref();
                }
            }
        }
        return frames;
    }

    /** Installs a confirmed peer attachment after the bootstrap flight. */
    static Pipe addBidi(Session session, long id) {
        var attachment = new Attach(false, 2, 0, 0, 0, -1, Double.NaN,
                Attach.OUT_ACTIVE, Attach.IN_OPEN, false, session.now());
        var pipe = new Pipe(id, new Pipe.InDir(new Pipe.InLane(0, false, false)), new Pipe.OutDir(TraceRunner.INFO),
                attachment, null);
        session.pipes.add(pipe);
        return pipe;
    }
}
