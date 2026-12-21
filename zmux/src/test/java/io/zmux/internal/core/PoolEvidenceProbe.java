package io.zmux.internal.core;

import io.zmux.CapacityLimits;
import io.zmux.internal.wire.TransportParams;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Optional;
import java.util.Random;

/**
 * Probes of the directional quality evidence for the pipe-pool host contract: publishing a protocol RTT estimate into
 * a session's outbound pipe, and a pair of sessions on a virtual link whose peer holds its acknowledgements until the
 * script releases them.
 */
public final class PoolEvidenceProbe {
    private PoolEvidenceProbe() {}

    /** Whether the pipe still has bytes that require an acknowledgement. */
    public static boolean awaitingAck(Session core, long pipe) {
        var sent = core.pipes.get(pipe).out().snd;
        return sent.cum() < sent.elicitEnd();
    }

    /** Requests an ACK snapshot without adding any ack-eliciting traffic. */
    public static void requestAckSnapshot(Session core, long pipe) {
        ((AckEngine) Poke.get(core, "ack")).ackNow();
        core.pipes.wakeWriters(pipe);
    }

    /** Publishes the current protocol RTT estimate of pipe at the time at, as an acknowledged sample would. */
    public static void protocolRtt(Session core, long pipe, long rttNanos, long at) {
        var estimate = core.pipes.get(pipe).out().snd.rtt();
        Poke.set(estimate, "has", true);
        Poke.set(estimate, "latest", rttNanos);
        Poke.set(estimate, "smoothed", rttNanos);
        Poke.set(estimate, "sampledAt", at);
        announce(core, pipe);
    }

    /** Publishes the same-source minimum RTT of pipe, observed at the time at. */
    public static void minimumRtt(Session core, long pipe, long rttNanos, long at) {
        var estimate = core.pipes.get(pipe).out().snd.rtt();
        Poke.set(estimate, "has", true);
        Poke.set(estimate, "min", rttNanos);
        Poke.set(estimate, "minAt", at);
        announce(core, pipe);
    }

    /** What the acknowledgement path does after an advance: retain the new samples and tell the view's observers. */
    private static void announce(Session core, long pipe) {
        var p = core.pipes.get(pipe);
        var health = p.mp().projection.snapshot();
        if (p.out().snd.qualityEvidence.observe(p.out().snd.quality(health.send(), core.now(), core.config()),
                core.publishedLoss(p.id), core.now())) ((SessionCapacity) Poke.get(core, "capacity")).changed();
    }

    /** The delivery measurement the owner published for the pipe, as its member view reports it. */
    public record Delivered(long start, long end, long bytes, double bytesPerSecond, String load) {}

    /**
     * An initiator with a pending write and a responder whose connection credit is exhausted by the first flight.
     * Time is virtual; the responder's acknowledgements wait until {@link #release}.
     */
    public static final class CreditLimited {
        private static final long ESTABLISH = 10 * Time.SECOND;
        private final AckSimTest.End client, server;
        private final ArrayList<Long> rates = new ArrayList<>();
        private final long origin;
        private long now = Time.SECOND;
        private boolean held;

        /** creditBytes: the connection credit the responder grants the initiator. */
        public CreditLimited(long creditBytes) throws Exception {
            client = endpoint(CoreConfig.Role.INITIATOR, 0);
            server = endpoint(CoreConfig.Role.RESPONDER, creditBytes);
            advance(now + ESTABLISH);
            origin = now;
            held = true;
            client.s.performanceFeedback((member, end, until, rtt, rate) -> { if (rate != 0) rates.add(rate); });
        }

        private static AckSimTest.End endpoint(CoreConfig.Role role, long credit) {
            boolean client = role == CoreConfig.Role.INITIATOR;
            var random = new Random(client ? 1 : 2);
            var cfg = CoreConfig.builder().role(role).transportRole(role).random(random).noAutotune(true)
                    .sessionPolicy(new CoreSessionPolicy(CapacityLimits.defaults().withSteadyAttachments(2)))
                    .psk(new byte[32]).declaredEndToEnd(true).keepAlive(CoreConfig.OFF)
                    .probeInterval(3600 * Time.SECOND).probeJitter(0);
            var params = cfg.local();
            params.present |= TransportParams.MULTIPATH | TransportParams.SESSION_CRYPTO;
            params.secretFlags |= TransportParams.SECRET_PSK;
            params.sessionCrypto = io.zmux.internal.join.SessionCrypto.supported();
            params.maxIdleTimeoutMillis = 0;
            random.nextBytes(params.sessionNonce);
            if (!client) params.initialMaxData = credit;
            var session = new Session(cfg.build(), Time.SECOND);
            var info = new CarrierInfo(Framing.BYTES, false, true, false, true);
            session.attachBootstrap(info, info);
            return new AckSimTest.End(session, new AckSimTest.Link(1e18, 1), Framing.BYTES, false);
        }

        /** The script's time zero in the session's clock: when the setup finished. */
        public long scriptTime() { return now - origin; }

        public void write(long bytes) throws Exception {
            var stream = client.s.streams().openStream(true);
            client.s.sending().write(stream, ByteBuffer.allocate(Math.toIntExact(bytes)), false);
            advance(now);
        }

        /** Moves virtual time to the script time at, nanoseconds after the setup. */
        public void advanceTo(long at) throws Exception { advance(origin + at); }

        /** Publishes the scripted delivery window of pipe 0, classified by the state of the session now. */
        public void script(long start, long end, long bytes) {
            client.s.recordClassifiedDelivery(0, origin + start, origin + end, bytes);
        }

        /** Lets the responder's acknowledgements reach the initiator from now on. */
        public void release() throws Exception {
            held = false;
            advance(now);
        }

        public long origin() { return origin; }

        public Optional<Delivered> delivery() {
            var pipe = client.s.pipes().get(0);
            var health = pipe.mp().projection.snapshot().send();
            return pipe.out().snd.quality(health, now, client.s.config()).delivery().map(d ->
                    new Delivered(d.start() - origin, d.end() - origin, d.bytes(), d.bytesPerSecond(), d.load().name()));
        }

        /** Performance observations with a rate that the session offered its candidate cache. */
        public long rateObservations() { return rates.size(); }

        private void advance(long to) throws Exception {
            for (;;) {
                client.s.setNow(now);
                server.s.setNow(now);
                client.deliver(now, held ? new AckSimTest.Link(1, 0) : server.out);
                server.deliver(now, client.out);
                for (var side : new AckSimTest.End[] {client, server}) {
                    if (DeadlineFixture.next(side.s) <= now) side.s.handleTimeout(now);
                    side.flush(now);
                }
                if (now == to) return;
                long timer = Math.min(DeadlineFixture.next(client.s), DeadlineFixture.next(server.s));
                long next = Math.min(to, Math.min(timer, Math.min(client.out.head(), held ? Time.NEVER : server.out.head())));
                if (next <= now) throw new AssertionError("virtual time stalled at " + now);
                now = next;
            }
        }
    }
}
