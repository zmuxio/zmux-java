package io.zmux.internal.core;

/** A carrier whose samples a test publishes, dated on the session clock. */
final class TestCounters implements CarrierCounters {
    private Sample sample;
    private int requests;

    void publish(long at, String source, long sent, long lost) { publish(new Sample(at, source, 0, sent, lost)); }

    void publish(Sample next) { sample = next; }

    @Override public Sample latest() { return sample; }

    @Override public long request() {
        requests++;
        return Time.SECOND;
    }

    int requests() { return requests; }
}
