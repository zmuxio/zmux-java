package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.wire.Frame;
import io.zmux.internal.wire.FrameDecoder;
import io.zmux.internal.wire.FrameKind;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

/**
 * Two sessions over pipes whose forward direction serializes at a rate that may change, and whose reverse direction has
 * only the delay. It steps from event to event of a virtual clock, so every delay is exact. The carriers take every write
 * at once and report no unsent bytes.
 */
final class SlowPipeSim {
    static final long MS = Time.MILLISECOND;
    static final int KIB = 1 << 10, MIB = 1 << 20;
    /** One message per record. */
    static final CarrierInfo CARRIER = new CarrierInfo(Framing.RECORDS, false, true, false, false);

    /** Bytes per second, some time after the start. */
    interface Rate {
        double at(long time);
    }

    static Rate steady(double rate) { return time -> rate; }

    static Rate drop(long at, double before, double after) { return time -> time < at ? before : after; }

    /** A time in which a pipe carries nothing, and loses nothing. */
    record Outage(int pipe, long from, long to) {}

    /** Lets a burst pass at once and then a steady rate, as a relay with a traffic allowance does. */
    static final class Allowance {
        private final double rate, burst;
        private double tokens;
        private long at;

        Allowance(double rate, double burst, long now) {
            this.rate = rate;
            this.burst = tokens = burst;
            at = now;
        }

        long take(long now, int n) {
            tokens = Math.min(burst, tokens + rate * (now - at) / 1e9) - n;
            at = now;
            return tokens < 0 ? now + (long) (-tokens / rate * 1e9) : now;
        }
    }

    private record Message(byte[] data, long at) {}

    private static final class Link {
        private final ArrayDeque<Message> queue = new ArrayDeque<>();
        private boolean requested;

        long head() { return queue.isEmpty() ? Time.NEVER : queue.getFirst().at; }
    }

    final Session[] end;
    final List<Pipe> pipes = new ArrayList<>();
    /** By end, then by pipe. */
    private final Link[][] links;
    private final boolean[] shared = {true, true};
    private final Rate[] rates;
    private final long[] busy;
    final Allowance[] allowance;
    long[] delay;
    List<Outage> outages = List.of();
    long now = Time.SECOND;
    /** When the pipes were settled. Until then they have only the delay. */
    long start = Time.NEVER;
    /** The pipe that carries nothing any more; -1: none. */
    private int dead = -1;
    /** The next event of the scenario. */
    private long wake = Time.NEVER;
    private int idle;
    private long turned;
    /** Runs before each turn. */
    private Step write = () -> {};
    /** How often each KiB of a stream was sent, times 256, and the pipe that carried it last. */
    private final Map<Long, int[]> carried = new HashMap<>();
    /** The most often any KiB was sent, and how many were sent. */
    int mostSent, sent;
    private final Batch batch = new Batch();
    private final FrameDecoder decoder = new FrameDecoder();

    private interface Step {
        void run() throws Exception;
    }

    SlowPipeSim(long delay, CoreConfig.Policy policy, Rate... rates) throws Exception { this(CARRIER, delay, policy, rates); }

    SlowPipeSim(CarrierInfo carrier, long delay, CoreConfig.Policy policy, Rate... rates) throws Exception {
        this(15, carrier, delay, policy, rates);
    }

    /** The seed sets when the sessions probe. */
    SlowPipeSim(int seed, CarrierInfo carrier, long delay, CoreConfig.Policy policy, Rate... rates) throws Exception {
        end = CounterSemanticsTest.bootstrapPair(carrier, c -> {
            c.policy(policy).random(new Random(seed));
            c.local().locator = new byte[] {1};
        });
        this.rates = rates;
        this.delay = new long[rates.length];
        Arrays.fill(this.delay, delay);
        busy = new long[rates.length];
        allowance = new Allowance[rates.length];
        links = new Link[2][rates.length];
        for (int k = 0; k < rates.length; k++) for (int i = 0; i < 2; i++) links[i][k] = new Link();
        for (int i = 0; i < 2; i++) {
            int side = i;
            end[i].pipes().sharedWriter(() -> shared[side] = true);
        }
        use(0);
        assertTrue(until(Time.SECOND, () -> end[0].path() instanceof PathSession && end[1].path() instanceof PathSession), "multipath not negotiated");
        while (pipes.size() < rates.length) use(RetainedRecoveryTest.join(end[0], end[1], carrier));
        // The first probe of the bootstrap pipe may take the whole interval.
        assertTrue(until(20 * Time.SECOND, () -> pipes.stream().allMatch(p -> p.mp().rtt().has())), "a pipe has no RTT sample");
        pause(6 * Time.SECOND);
        start = now;
        for (Pipe p : pipes) assertEquals(Attach.OUT_ACTIVE, p.mp().out());
    }

    private void use(long id) {
        for (int i = 0; i < 2; i++) {
            Link link = links[i][pipes.size()];
            end[i].pipes().writer(id, 0, () -> link.requested = true, () -> {});
        }
        pipes.add(end[0].pipes().get(id));
    }

    void close() { for (Session s : end) s.finishClose(); }

    /** Writes what side i wants to write now, on the session's grants. */
    private void flush(int i) throws Exception {
        Session s = end[i];
        for (int turns = 0; ; turns++) {
            if (turns > 10000) fail("writer spins");
            if (shared[i]) {
                shared[i] = false;
                s.routeOutput();
            }
            boolean wrote = false;
            for (int k = 0; k < pipes.size(); k++) {
                Link link = links[i][k];
                if (!link.requested) continue;
                link.requested = false;
                long id = pipes.get(k).id;
                Pipe p = s.pipes().get(id);
                if (p == null || p.out() == null || !s.pollReady(id, 0, batch, Session.DEFAULT_BATCH, 0, now, () -> -1)) continue;
                wrote = true;
                for (ByteBuffer m : BatchFixture.messages(batch)) {
                    byte[] data = new byte[m.remaining()];
                    m.get(data);
                    if (i == 0) trace(k, data);
                    if (k != dead) link.queue.add(new Message(data, i == 0 ? serialize(k, data.length) : now + delay[k]));
                }
                s.writeDone(batch, null, now);
            }
            if (!wrote && !shared[i]) return;
        }
    }

    private long serialize(int k, int n) {
        if (now < start) return now + delay[k];
        long begin = Math.max(busy[k], now);
        for (Outage o : outages) {
            if (o.pipe == k && begin - start >= o.from && begin - start < o.to) begin = start + o.to;
        }
        double rate = rates[k].at(begin - start);
        if (allowance[k] != null) begin = allowance[k].take(begin, n);
        busy[k] = begin + (long) (n * 1e9 / rate);
        return busy[k] + delay[k];
    }

    /** A copy never goes on the pipe that carries the original. */
    private void trace(int k, byte[] record) throws Exception {
        var data = ByteBuffer.wrap(record);
        decoder.ackTime(end[0].features().ackTime());
        for (int at = 0; at < record.length; ) {
            Frame f = new Frame();
            at += decoder.decode(data, at, record.length, f);
            if (f.kind != FrameKind.STREAM) continue;
            for (int b = Math.toIntExact((f.offset + KIB - 1) / KIB); (long) b * KIB < f.offset + f.dataLen; b++) {
                int[] seen = carried.computeIfAbsent(f.streamId, id -> new int[64]);
                if (b >= seen.length) {
                    seen = Arrays.copyOf(seen, 2 * b);
                    carried.put(f.streamId, seen);
                }
                if (seen[b] == 0) sent++;
                else if ((seen[b] & 0xff) == k) {
                    fail("stream " + f.streamId + " offset " + b * KIB + " sent twice on pipe " + k + " after " + (now - start) / MS + " ms");
                }
                seen[b] = (((seen[b] >> 8) + 1) << 8) | k;
                mostSent = Math.max(mostSent, seen[b] >> 8);
            }
        }
    }

    private void turn() throws Exception {
        write.run();
        boolean due = false, fired = false;
        for (Link[] side : links) for (Link link : side) due |= link.head() <= now;
        for (int i = 0; i < 2; i++) {
            Session s = end[i];
            s.setNow(now);
            for (int k = 0; k < pipes.size(); k++) {
                Link link = links[1 - i][k];
                while (link.head() <= now) {
                    var data = ByteBuffer.wrap(link.queue.removeFirst().data);
                    if (s.pipes().get(pipes.get(k).id) == null) continue;
                    s.receiveMessage(pipes.get(k).id, 0, new ReadBuf(data, null), data, 0, data.limit(), now);
                }
            }
            if (DeadlineFixture.next(s) <= now) {
                s.handleTimeout(now);
                fired = true;
            }
            if (dead < 0) assertNull(s.error());
            else if (s.error() != null) return;
            flush(i);
        }
        // A timer that is due again as soon as it fired, while nothing arrives, keeps a driver busy for nothing.
        if (!fired || due || now > turned + Time.MICROSECOND) idle = 0;
        else idle++;
        turned = now;
        if (idle > 100) fail("timers fire to no effect " + (now - start) / MS + " ms after the start");
    }

    interface Check {
        boolean done() throws Exception;
    }

    /** Runs until done or for time. */
    boolean until(long time, Check done) throws Exception {
        long limit = now + time;
        while (true) {
            turn();
            take();
            if (done.done()) return true;
            if (now >= limit) return false;
            long next = Math.min(Math.min(limit, wake), Math.min(DeadlineFixture.next(end[0]), DeadlineFixture.next(end[1])));
            for (Link[] side : links) for (Link link : side) next = Math.min(next, link.head());
            now = Math.max(next, now + Time.MICROSECOND);
        }
    }

    void pause(long time) throws Exception { until(time, () -> false); }

    int suspicions() {
        int n = 0;
        for (Pipe p : pipes) n += (int) end[0].pipeStats(p.id, now, now).suspectCount();
        return n;
    }

    /** One application writer: size bytes, or count messages of size bytes, one after every. */
    private static final class Source {
        final int flow;
        final Stream stream;
        final Waiter waiter = new Waiter() {
            @Override public void wake() {}
        };
        long left, next;
        long read;
        boolean eof;
        Stream peer;
        long bound = -1;

        Source(int flow, Stream stream, long left, long next) {
            this.flow = flow;
            this.stream = stream;
            this.left = left;
            this.next = next;
        }
    }

    /**
     * n streams that send the same: one body of size bytes, or count messages of size bytes, one after every. They begin
     * at after the start, or after the end of flow number after (from 1; 0: none).
     */
    record Flow(long at, int after, int n, int size, long every, int count, boolean fin) {
        static Flow bulk(int n, int size) { return new Flow(0, 0, n, size, 0, 1, false); }

        static Flow messages(int size, long every, int count) { return new Flow(0, 0, 1, size, every, count, false); }

        Flow from(long at, int after) { return new Flow(at, after, n, size, every, count, fin); }

        Flow finished() { return new Flow(at, after, n, size, every, count, true); }

        long total() { return (long) size * count; }
    }

    /** A change of the sender's settings for a pipe, or its graceful removal. */
    record Change(long at, int pipe, long priority, boolean standby, boolean drain) {}

    /** How long a flow took until the peer had read its data, and its end; -1: not in time. */
    record Took(long data, long end) {}

    /** How often a direction changed its pipe. */
    int moves;

    private static final byte[] BODY = new byte[32 * MIB];
    private final ByteBuffer inbox = ByteBuffer.allocate(64 * KIB);

    /** Runs the flows until the peer has read them all, for at most limit. */
    Took[] play(long limit, List<Change> changes, Flow... flows) throws Exception {
        long begin = now;
        long[] begun = new long[flows.length];
        long[] data = new long[flows.length], ended = new long[flows.length];
        Arrays.fill(begun, -1);
        Arrays.fill(data, -1);
        Arrays.fill(ended, -1);
        var sources = new ArrayList<Source>();
        var rest = new ArrayList<>(changes);
        write = () -> {
            wake = Time.NEVER;
            end[0].setNow(now);
            for (var it = rest.iterator(); it.hasNext(); ) {
                Change c = it.next();
                if (!due(begin + c.at)) continue;
                it.remove();
                long id = pipes.get(c.pipe).id;
                if (c.drain) end[0].removePipe(id, true);
                else end[0].setPipe(id, Tiers.PipeSettings.builder().sendPriority(c.priority).sendStandby(c.standby).build());
            }
            for (int i = 0; i < flows.length; i++) {
                Flow f = flows[i];
                if (begun[i] >= 0 || (f.after != 0 && ended[f.after - 1] < 0)) continue;
                if (!due(f.at + (f.after == 0 ? begin : begun[f.after - 1] + ended[f.after - 1]))) continue;
                begun[i] = now;
                for (int k = 0; k < f.n; k++) sources.add(new Source(i, end[0].streams().openStream(true), f.total(), now));
            }
            for (Source x : sources) write(flows[x.flow], x);
        };
        until(limit, () -> {
            boolean[] missing = new boolean[flows.length], open = new boolean[flows.length];
            accept(sources);
            for (Source x : sources) {
                Flow f = flows[x.flow];
                long bound = x.stream.snd.mps() == null ? -1 : x.stream.snd.mps().sched.bound();
                if (x.bound >= 0 && bound >= 0 && bound != x.bound) moves++;
                x.bound = bound;
                read(x);
                missing[x.flow] |= x.read != f.total();
                open[x.flow] |= x.read != f.total() || (f.fin && !x.eof);
            }
            boolean done = true;
            for (int i = 0; i < flows.length; i++) {
                if (begun[i] >= 0 && !missing[i] && data[i] < 0) data[i] = now - begun[i];
                if (begun[i] >= 0 && !open[i] && ended[i] < 0) {
                    ended[i] = now - begun[i];
                    wake = now; // for what waits for it
                }
                done &= ended[i] >= 0;
            }
            return done;
        });
        write = () -> {};
        wake = Time.NEVER;
        Took[] took = new Took[flows.length];
        for (int i = 0; i < took.length; i++) took[i] = new Took(data[i], ended[i]);
        return took;
    }

    private boolean due(long at) {
        if (now < at) wake = Math.min(wake, at);
        return now >= at;
    }

    private void write(Flow f, Source x) throws Exception {
        while (x.left != 0 && due(x.next)) {
            int n = (int) Math.min(f.size, x.left);
            int k = end[0].sending().write(x.stream, ByteBuffer.wrap(BODY, 0, n), f.fin && n == x.left);
            x.left -= k;
            if (f.every != 0) assertEquals(n, k, "a message fits in the send buffer");
            x.next += f.every;
            if (k < n) {
                end[0].sending().waitWrite(x.stream, x.waiter, n - k);
                return;
            }
            end[0].sending().waitWrite(x.stream, x.waiter, 0);
        }
    }

    private void accept(List<Source> sources) {
        for (Stream s; (s = end[1].streams().acceptStream(true)) != null; ) {
            for (Source x : sources) if (x.stream.idSet() && x.stream.id() == s.id()) x.peer = s;
        }
    }

    private void read(Source x) throws Exception {
        while (x.peer != null && !x.eof) {
            var got = end[1].receiving().read(x.peer, inbox.clear());
            x.read += got.n();
            x.eof = got.fin();
            if (got.n() == 0) return;
        }
    }

    Stream stream;
    private Stream peer;
    /** The bytes offered on the stream and read from it; each byte tells its place. */
    private long offered, taken;
    private final Waiter waiter = new Waiter() {
        @Override public void wake() {}
    };

    /** Writes n more bytes on the one stream of this kind and runs until the peer read them all. */
    void send(int n, long limit) throws Exception {
        offer(n);
        assertTrue(until(limit, () -> taken == offered), () -> "read " + taken + " of " + offered);
    }

    private static byte place(long at) { return (byte) (3 + at * 7 + (at >> 14)); }

    /** Writes n more bytes on the one stream of this kind as time goes on. */
    void offer(int n) throws Exception {
        if (stream == null) stream = end[0].streams().openStream(true);
        var left = ByteBuffer.allocate(n);
        for (int i = 0; i < n; i++) left.put(i, place(offered + i));
        offered += n;
        write = () -> {
            if (!left.hasRemaining() || end[0].error() != null) return;
            end[0].setNow(now);
            end[0].sending().write(stream, left, false);
            end[0].sending().waitWrite(stream, waiter, left.remaining());
        };
    }

    private void take() throws Exception {
        if (stream == null || end[1].error() != null) return;
        if (peer == null) peer = end[1].streams().acceptStream(true);
        while (peer != null) {
            int n = end[1].receiving().read(peer, inbox.clear()).n();
            if (n == 0) return;
            for (int i = 0; i < n; i++) if (inbox.get(i) != place(taken + i)) fail("wrong byte at " + (taken + i));
            taken += n;
        }
    }

    record Killed(long suspect, long failed) {}

    /**
     * Writes n more bytes, waits, silences the pipe with the most bytes in flight, and reports how long after its last
     * acknowledgement it turned suspect, and how long after its death it failed.
     */
    Killed kill(int n, long wait, long limit) throws Exception {
        offer(n);
        turn();
        pause(wait);
        long most = 0;
        for (int k = 0; k < pipes.size(); k++) {
            long flight = pipes.get(k).out().snd.so() - pipes.get(k).out().snd.cum();
            if (flight > most) {
                most = flight;
                dead = k;
            }
        }
        assertTrue(most > 0, "nothing in flight");
        for (Link[] side : links) side[dead].queue.clear();
        Pipe p = pipes.get(dead);
        assertEquals(Attach.OUT_ACTIVE, p.mp().out(), "the pipe was suspect before it died");
        long died = now;
        long[] at = {died, p.out().snd.cum(), -1};
        until(limit, () -> {
            int out = p.mp().out();
            // The last word of the pipe: an acknowledgement due before may still arrive on another one.
            if (at[1] != p.out().snd.cum()) {
                at[0] = now;
                at[1] = p.out().snd.cum();
            }
            if (at[2] < 0 && out != Attach.OUT_ACTIVE) at[2] = now - at[0];
            return out != Attach.OUT_ACTIVE && out != Attach.OUT_SUSPECT;
        });
        return new Killed(at[2], now - died);
    }
}
