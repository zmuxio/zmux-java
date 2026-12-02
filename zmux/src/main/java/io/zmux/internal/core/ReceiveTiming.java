package io.zmux.internal.core;

import java.util.ArrayDeque;

/** ACK Time observations for one ordered inbound lane. */
final class ReceiveTiming {
    private record Observation(long at, long offset, long srtt) {}

    enum Update { REPEATED, OBSERVED, RESET }

    record Estimate(long at, long expires, long queue, long downlink) {}

    private final ArrayDeque<Observation> observations = new ArrayDeque<>();
    private final ArrayDeque<Observation> minima = new ArrayDeque<>();
    private long peerTime = -1;
    private long receipt;
    private long generation;
    private Observation previous;

    long generation() { return generation; }

    int count() { return observations.size(); }

    Update observe(long now, long timestamp, long srtt, long window) {
        if (timestamp == peerTime) return Update.REPEATED;
        boolean reset = false;
        if (peerTime >= 0) {
            long peerElapsed = timestamp - peerTime;
            long elapsed = Time.sub(now, receipt);
            long allowance = Math.max(Time.SECOND, Time.mul(srtt, 4));
            long drift = Math.ceilDiv(elapsed, 2_000 * Time.MICROSECOND);
            long allowedPeerElapsed = Time.add(Time.add(elapsed, allowance), drift * Time.MICROSECOND);
            reset = peerElapsed < 0 || peerElapsed > allowedPeerElapsed / Time.MICROSECOND;
            if (reset) {
                observations.clear();
                minima.clear();
                generation++;
            }
        }
        peerTime = timestamp;
        receipt = now;
        expire(now, window);
        var point = new Observation(now, now / Time.MICROSECOND - timestamp, srtt);
        previous = observations.peekLast();
        observations.addLast(point);
        while (!minima.isEmpty() && compare(minima.getLast(), point) >= 0) minima.removeLast();
        minima.addLast(point);
        return reset ? Update.RESET : Update.OBSERVED;
    }

    private static int compare(Observation a, Observation b) {
        int order = Long.compare(a.offset, b.offset);
        return order != 0 ? order : Long.compare(a.at % Time.MICROSECOND, b.at % Time.MICROSECOND);
    }

    private void expire(long now, long window) {
        while (!observations.isEmpty() && now >= Time.add(observations.getFirst().at, window)) {
            if (observations.removeFirst() == minima.getFirst()) minima.removeFirst();
        }
    }

    Estimate estimate(long now, long window) {
        expire(now, window);
        if (observations.size() < 2) return null;
        var current = observations.getLast();
        var minimum = minima.getFirst();
        long supports = Math.min(previous.at, minimum.at);
        long queue = Time.add(Time.mul(current.offset - minimum.offset, Time.MICROSECOND),
                current.at % Time.MICROSECOND - minimum.at % Time.MICROSECOND);
        long downlink = minimum.srtt < 0 ? -1 : Time.add(minimum.srtt / 2, queue);
        return new Estimate(current.at, Time.add(supports, window), queue, downlink);
    }
}
