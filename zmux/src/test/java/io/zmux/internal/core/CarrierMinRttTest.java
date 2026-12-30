package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

/** A carrier minimum RTT of zero is a sample; only -1 means the carrier reports none. */
class CarrierMinRttTest {
    @Test
    void zeroIsASampleAndMinusOneIsNone() {
        for (boolean reported : new boolean[] {false, true}) {
            var session = new Session(CoreConfig.defaults(), 0);
            try {
                var tuner = session.tuner;
                long w = session.conn.window();
                tuner.loopRtt(5 * Time.MILLISECOND, 0);
                if (reported) tuner.carrierMinRtt(0);
                assertEquals(reported ? 0 : -1, tuner.carrierMinRtt());
                var stream = new Stream(true, true);
                StreamRecv.initWindow(stream, w);
                session.conn.received(w / 4);
                tuner.data(stream, 0, w / 4, 0, w / 4, 0);
                session.conn.received(3 * w / 4);
                tuner.data(stream, w / 4, w, w / 4, 3 * w / 4, 5 * Time.MILLISECOND);
                tuner.connUpdate();
                assertEquals(reported ? w : 2 * w, session.conn.window());
                StreamRecv.stopTuning(stream);
            } finally { session.finishClose(); }
        }
    }
}
