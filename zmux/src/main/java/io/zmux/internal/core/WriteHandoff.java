package io.zmux.internal.core;

import java.util.ArrayList;

/** Protocol evidence belonging to one physical write, published when that write is dispatched. */
final class WriteHandoff {
    private long position, elicitEnd, epochAnswer;
    private int records, pingRequests;
    private boolean activity, traffic, nonPing, constrained, ping, suspicion, revalidation;
    final LongList deliveryEnds = new LongList();
    final ArrayList<Pipe> abandons = new ArrayList<>(0);
    final ArrayList<FrameDesc> descs = new ArrayList<>(0);
    final ArrayList<Integer> descRecs = new ArrayList<>(0);

    long position() { return position; }
    long elicitEnd() { return elicitEnd; }
    long epochAnswer() { return epochAnswer; }
    int records() { return records; }
    int pingRequests() { return pingRequests; }
    boolean activity() { return activity; }
    boolean traffic() { return traffic; }
    boolean nonPing() { return nonPing; }
    boolean constrained() { return constrained; }
    boolean ping() { return ping; }
    boolean suspicion() { return suspicion; }
    boolean revalidation() { return revalidation; }

    void constrainDelivery() { constrained = true; }
    void answerEpoch(long epoch) { epochAnswer = epoch; }
    void wroteTraffic() { traffic = true; }
    void wroteActivity() { activity = nonPing = true; }
    void wroteData() { activity = traffic = nonPing = true; }

    void wrotePingRequest() {
        activity = true;
        pingRequests++;
    }

    void wrotePipePing(boolean recovery) {
        ping = true;
        suspicion |= recovery;
    }

    void wroteRevalidation() { revalidation = true; }

    void addFrame(FrameDesc desc) {
        descs.add(desc);
        descRecs.add(records);
    }

    void addRecord(int size, boolean elicits, boolean trackDelivery) {
        records++;
        position += Batch.positionBytes(size);
        if (elicits) {
            if (trackDelivery) deliveryEnds.addBounded(position, FrameHistory.SLOTS);
            elicitEnd = position;
        }
    }

    void shorten(long recordEnd, int removed, boolean removedRecord) {
        if (removedRecord) records--;
        position -= removed;
        if (elicitEnd >= recordEnd) elicitEnd -= removed;
        deliveryEnds.shortenFrom(recordEnd, removed);
    }

    void clear() {
        position = elicitEnd = epochAnswer = 0;
        records = pingRequests = 0;
        activity = traffic = nonPing = constrained = ping = suspicion = revalidation = false;
        deliveryEnds.clear();
        abandons.clear();
        descs.clear();
        descRecs.clear();
    }
}
