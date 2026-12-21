package io.zmux.internal.core;

import java.util.ArrayList;

/** Protocol evidence belonging to one physical write, published when that write is dispatched. */
final class WriteHandoff {
    private long position, paced, elicitEnd, epochAnswer;
    private int records, pingRequests;
    private boolean activity, traffic, nonPing, constrained, ping, suspicion, revalidation;
    final LongList deliveryEnds = new LongList();
    private static final java.util.List<Pipe> NO_ABANDONS = java.util.Collections.emptyList();
    private static final java.util.List<FrameDesc> NO_FRAMES = java.util.Collections.emptyList();
    java.util.List<Pipe> abandons = NO_ABANDONS;
    java.util.List<FrameDesc> descs = NO_FRAMES;
    private int[] recordsByFrame;

    void abandon(Pipe pipe) {
        if (abandons == NO_ABANDONS) abandons = new ArrayList<>(1);
        abandons.add(pipe);
    }

    int recordOf(int frame) { return recordsByFrame[frame]; }

    long paced() { return paced; }

    void addPaced(long bytes) { paced += bytes; }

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

    private boolean streamData;
    boolean streamData() { return streamData; }

    void addFrame(FrameDesc desc) {
        if (desc.kind() == FrameDesc.Kind.STREAM && desc.n() > 0 && !desc.copy()) streamData = true;
        int n = descs.size();
        if (recordsByFrame == null) {
            recordsByFrame = new int[4];
            descs = new ArrayList<>(4);
        } else if (n == recordsByFrame.length) {
            recordsByFrame = java.util.Arrays.copyOf(recordsByFrame, n * 2);
        }
        recordsByFrame[n] = records;
        descs.add(desc);
    }

    void addRecord(int size, boolean elicits, boolean trackDelivery) {
        records++;
        position += Batch.positionBytes(size);
        if (elicits) {
            if (trackDelivery) deliveryEnds.addBounded(position, Batch.MAX_CODEC_ENTRIES);
            elicitEnd = position;
        }
    }

    void shorten(long recordEnd, int removed, boolean removedRecord) {
        if (removedRecord) records--;
        position -= removed;
        if (elicitEnd >= recordEnd) elicitEnd -= removed;
        deliveryEnds.shortenFrom(recordEnd, removed);
    }

    private ArrayList<java.util.function.LongConsumer> observations;

    void observe(java.util.function.LongConsumer event) {
        if (observations == null) observations = new ArrayList<>();
        observations.add(event);
    }

    void dispatched(long now) {
        if (observations == null) return;
        for (var event : observations) event.accept(now);
        observations.clear();
    }

    void clear() {
        if (observations != null) observations.clear();
        streamData = false;
        position = paced = elicitEnd = epochAnswer = 0;
        records = pingRequests = 0;
        activity = traffic = nonPing = constrained = ping = suspicion = revalidation = false;
        deliveryEnds.clear();
        if (abandons != NO_ABANDONS) abandons.clear();
        if (descs != NO_FRAMES) descs.clear();
    }
}
