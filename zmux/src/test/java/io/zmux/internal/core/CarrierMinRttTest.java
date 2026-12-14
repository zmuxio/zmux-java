package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

/** A carrier minimum RTT of zero is a sample; only -1 means the carrier reports none. */
class CarrierMinRttTest {
    @Test
    void zeroIsASampleAndMinusOneIsNone() {
        WindowTuner tuner = new Session(CoreConfig.defaults(), 0).tuner;
        assertEquals(-1, tuner.carrierMinRtt());
        tuner.carrierMinRtt(0);
        assertEquals(0, tuner.carrierMinRtt());
    }
}
