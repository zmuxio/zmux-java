package io.zmux.internal.core;

import static io.zmux.carrier.HandshakeShaper.UnitPlan.NONE;
import static io.zmux.internal.core.Time.SECOND;
import static io.zmux.internal.join.Framing.STREAM;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.join.Hello;
import io.zmux.internal.join.Mode;
import io.zmux.internal.memory.MemoryBudget;
import io.zmux.internal.wire.TransportError;
import io.zmux.internal.wire.TransportParams;
import io.zmux.seal.SecureCarrierException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Replay every enqueue and delivery on the virtual links, including the empty prefix. */
@Timeout(90)
class CutStepsTest {
    private static final long SETUP = 2 * SECOND, GRACE = 3 * SECOND, IDLE = 4 * SECOND;
    private static final CarrierInfo INFO = new CarrierInfo(Framing.BYTES, false, true, false, true);
    private enum Fault { EOF, RESET, HALF, SINK, BLOCK, ONE_WAY }
    private enum Script { TRAFFIC, PEER, TOGETHER, ABORT, MULTI, RESUME, DISABLED }
    private record Step(long pipe, int from, int bytes, boolean write, boolean exhaustive, boolean transferring) {}
    private record Cut(int at, int from, int prefix, Fault fault, long target) {
        boolean affects(long pipe, int writer) {
            if (target >= 0 && target != pipe) return false;
            return writer == from || (fault != Fault.ONE_WAY && fault != Fault.HALF);
        }
    }

    private static void configure(CoreConfig.Builder c, Script script) {
        c.random(new Random(13)).datagrams(true).handshakeTimeout(SETUP).joinTimeout(SETUP)
                .keepAlive(CoreConfig.OFF).deadTimeout(CoreConfig.OFF).localIdleTimeout(IDLE)
                .budget(new MemoryBudget(64L << 20, null))
                .test(new CoreConfig.TestHooks(true, null, 55, 0, Map.of(), 0, null));
        if (script == Script.MULTI) c.policy(CoreConfig.Policy.SPREAD_ROUND_ROBIN).spreadChunk(8192).probation(0).redundancy(false);
        var l = c.local();
        l.maxIdleTimeoutMillis = 4000;
        if (script == Script.DISABLED) {
            l.maxIdleTimeoutMillis = 0;
            c.localIdleTimeout(0).handshakeTimeout(Time.NEVER);
        }
        l.maxStreamDataBidiRemote = 16384;
        l.present |= TransportParams.DATAGRAM;
        l.maxDatagramFrameSize = 65535;
        if (script == Script.MULTI || script == Script.RESUME) l.locator = new byte[] {1};
        if (script == Script.RESUME) {
            l.present |= TransportParams.RESUME;
            l.resumeGraceMillis = 3000;
            c.resume(GRACE);
        }
    }

    private static final class Signal extends Waiter {
        boolean fired;
        @Override public void wake() { fired = true; }
    }

    private static final class Replay {
        final Session[] ends;
        final List<Step> trace = new ArrayList<>();
        final Cut cut;
        final long code;
        final Signal joined = new Signal();
        final Batch batch = new Batch();
        final Batch[][] pending = new Batch[2][2];
        final AckSimTest.Link link = new AckSimTest.Link(Double.POSITIVE_INFINITY, 0);
        long now, second;
        boolean hit, joining, transferring, exhaustive = true;
        byte[] original;
        Stream unfinished;
        Joins.PeerJoin pendingJoin;

        Replay(Script script, Cut cut) throws Exception {
            this.cut = cut;
            code = script == Script.TOGETHER ? 0 : 42;
            if (script == Script.MULTI || script == Script.RESUME) {
                ends = CounterSemanticsTest.bootstrapPair(INFO, c -> configure(c, script));
            } else {
                ends = new Session[2];
                for (int i = 0; i < 2; i++) {
                    var role = i == 0 ? CoreConfig.Role.INITIATOR : CoreConfig.Role.RESPONDER;
                    var c = CoreConfig.builder().role(role).transportRole(role);
                    configure(c, script);
                    ends[i] = new Session(c.build(), 0);
                    ends[i].attachBootstrap(INFO, INFO);
                }
            }
        }

        int deliver(long pipe, int from, byte[] data, int size) {
            var buf = ByteBuffer.wrap(data, 0, size);
            var root = new ReadBuf(buf, null);
            try { return ends[1 - from].receive(pipe, 0, root, buf, 0, size, now); }
            finally { root.unref(); }
        }

        boolean reached() { return cut != null && cut.at == trace.size(); }

        boolean move() throws Exception {
            boolean progress;
            do {
                progress = false;
                for (int from = 0; from < 2; from++) {
                    var sender = ends[from];
                    for (long pipe : pipes()) {
                        if (sender.pipes().get(pipe) == null) continue;
                        boolean broken = hit && cut.affects(pipe, from);
                        if (broken && cut.fault == Fault.BLOCK) {
                            int index = pipe == 0 ? 0 : 1;
                            if (pending[from][index] == null) {
                                var held = new Batch();
                                if (sender.pollTransmit(pipe, 0, held, Session.DEFAULT_BATCH, now)) pending[from][index] = held;
                            }
                            continue;
                        }
                        if (!sender.pollTransmit(pipe, 0, batch, Session.DEFAULT_BATCH, now)) continue;
                        byte[] bytes = BatchFixture.flat(batch);
                        boolean shutdown = batch.shutdown();
                        sender.writeDone(batch, broken && cut.fault == Fault.RESET ? new IOException("reset") : null, now);
                        if (shutdown) sender.outputShut(pipe, 0, now);
                        if (bytes.length == 0) continue;
                        progress = true;
                        if (broken) continue;
                        link.send(now, bytes);
                        assertEquals(now, link.at.remove()[0]);
                        byte[] data = link.data.remove();
                        if (!hit) {
                            trace.add(new Step(pipe, from, data.length, true, exhaustive, transferring));
                            if (reached()) {
                                int n = cut.affects(pipe, from) ? cut.prefix : data.length;
                                int used = n == 0 ? 0 : deliver(pipe, from, data, n);
                                interrupt(pipe, used < n);
                                return false;
                            }
                        }
                        int used = deliver(pipe, from, data, data.length);
                        if (!hit) {
                            assertEquals(data.length, used);
                            trace.add(new Step(pipe, from, data.length, false, exhaustive, transferring));
                            if (reached()) {
                                interrupt(pipe, false);
                                return false;
                            }
                        }
                    }
                }
            } while (progress);
            return true;
        }

        long[] pipes() { return second == 0 ? new long[] {0} : new long[] {0, second}; }

        void interrupt(long id, boolean partial) throws Exception {
            hit = true;

            if (cut.fault == Fault.EOF || cut.fault == Fault.RESET || cut.fault == Fault.HALF) {
                for (long p : pipes()) {
                    for (int from : new int[] {cut.from, 1 - cut.from}) {
                        if (!cut.affects(p, from)) continue;
                        var reader = ends[1 - from];
                        boolean reset = cut.fault == Fault.RESET;
                        reader.pipeEnded(p, 0, !reset, partial && from == cut.from && p == id,
                                reset ? new IOException("reset") : null, now);
                    }
                }
            }
            if (joining && cut.target == 0 && !ends[0].isClosing() && !ends[1].isClosing()) return;
            if (pendingJoin != null) ends[1].unconfirmedEnded(pendingJoin);
            move();
            if (cut.target >= 0 && !exhaustive && (transferring || cut.target != 0)) survive();
            settle();
        }

        void advance(long end) throws Exception {
            do {
                long at = end;
                for (var s : ends) {
                    long due = DeadlineFixture.next(s);
                    if (due > now) at = Math.min(at, due);
                }
                dispatch(at);
            } while (now < end);
        }

        void dispatch(long at) throws Exception {
            now = at;
            for (var s : ends) {
                s.setNow(now);
                if (DeadlineFixture.next(s) <= now) s.handleTimeout(now);
            }
            move();
        }

        void survive() throws Exception {
            var a = ends[0];
            if (unfinished != null) assertEquals(8192, a.sending().write(unfinished, ByteBuffer.wrap(original, 8192, 8192), true));
            if (original != null) verify(true, original);
            byte[] bytes = new byte[4097];
            new Random(17).nextBytes(bytes);
            var out = a.streams().openStream(false);
            assertEquals(bytes.length, a.sending().write(out, ByteBuffer.wrap(bytes), true));
            verify(false, bytes);
            for (var s : ends) {
                assertNull(s.error());
                s.close(42, null);
            }
        }

        void verify(boolean bidi, byte[] bytes) throws Exception {
            var b = ends[1];
            var got = ByteBuffer.allocate(bytes.length + 1);
            Stream in = null;
            boolean fin = false;
            for (long deadline = now + IDLE; !fin && now < deadline;) {
                advance(now + 10 * Time.MILLISECOND);
                if (in == null) in = b.streams().acceptStream(bidi);
                if (in != null) fin = b.receiving().read(in, got).fin();
            }
            assertTrue(fin);
            assertEquals(ByteBuffer.wrap(bytes), got.flip());
        }

        void releaseWrites() {
            for (int from = 0; from < 2; from++) {
                for (var held : pending[from]) {
                    if (held != null) ends[from].writeDone(held, new IOException("carrier closed"), now);
                }
            }
        }

        void settle() throws Exception {
            long start = now;
            long[] due = new long[2];
            var signals = new ArrayList<Signal>();
            for (int i = 0; i < 2; i++) {
                var s = ends[i];
                var closed = new Signal();
                if (!s.waitClosed(closed)) signals.add(closed);
                if (!s.isClosing()) {
                    var open = new Signal();
                    var accept = new Signal();
                    s.streams().waitOpen(true, open);
                    s.streams().waitAccept(false, accept);
                    signals.add(open);
                    signals.add(accept);
                }
                if (hit && cut.target < 0 && (cut.fault == Fault.BLOCK || cut.fault == Fault.SINK
                        || (cut.fault == Fault.ONE_WAY && i != cut.from))) {
                    due[i] = switch (s.state()) {
                        case ESTABLISHING -> SETUP;
                        case ACTIVE, DRAINING -> IDLE - start;
                        case SUSPENDED -> GRACE;
                        default -> 0;
                    };
                }
            }
            for (long boundary : new long[] {SETUP, GRACE, IDLE, SETUP + GRACE}) {
                advance(start + boundary - 1);
                for (int i = 0; i < 2; i++) if (due[i] == boundary) assertNull(ends[i].error());
                advance(start + boundary);
                for (int i = 0; i < 2; i++) {
                    if (boundary == SETUP && due[i] == IDLE && ends[i].state() == SessionState.SUSPENDED) due[i] = SETUP + GRACE;
                    if (due[i] != boundary) continue;
                    var kind = start > 0 ? SessionError.Kind.IDLE : boundary == SETUP ? SessionError.Kind.HANDSHAKE_TIMEOUT
                            : boundary == IDLE ? SessionError.Kind.IDLE : SessionError.Kind.RESUME_TIMEOUT;
                    assertNotNull(ends[i].error());
                    assertEquals(kind, ends[i].error().kind());
                }
            }
            // Total ACK wait or read drain, close handoff and linger.
            advance(now + IDLE + 2 * Session.MAX_LINGER);
            releaseWrites();
            for (var s : ends) {
                assertEquals(SessionState.CLOSED, s.state());
                assertEquals(Time.NEVER, DeadlineFixture.next(s));
                var error = s.error();
                switch (error.kind()) {
                    case APPLICATION -> assertEquals(code, error.code());
                    case TRANSPORT -> assertTrue(error.remote() && (error.code() == TransportError.NO_VIABLE_PATH
                            || error.code() == TransportError.RESUME_TIMEOUT), error::message);
                    case HANDSHAKE_TIMEOUT, PIPES_LOST, RESUME_TIMEOUT, IDLE -> { }
                    default -> fail(error.message());
                }
                var wakes = new ArrayList<Waiter>();
                s.outbox().takeWakes(wakes);
                wakes.forEach(Waiter::wake);
                assertFalse(s.outbox().hasWakes());
                assertThrows(CoreException.class, () -> s.streams().openStream(true));
                assertNull(s.streams().acceptStream(false));
                var g = s.statsSnapshot().gauges();
                assertEquals(0, g.memory().retained());
                assertEquals(0, g.streamsActive() | g.sendBuffered() | g.recvBuffered() | g.retained(), g::toString);
                assertEquals(0, s.sharedBudget().used(), () -> s.sharedBudget().ledger().snapshot().toString());
            }
            if (second != 0) {
                assertTrue(joined.fired);
                ends[0].cancelPeerAttachedWait(joined);
                assertNull(joined.list);
            }
            for (var sig : signals) assertTrue(sig.fired && sig.list == null);
        }

        boolean traffic() throws Exception {
            var a = ends[0];
            var b = ends[1];
            var out = a.streams().openStream(true);
            byte[] data = new byte[16385];
            new Random(7).nextBytes(data);
            assertEquals(data.length, a.sending().write(out, ByteBuffer.wrap(data), true));
            if (!move()) return false;
            var in = b.streams().acceptStream(true);
            var read = ByteBuffer.allocate(data.length);
            while (read.hasRemaining()) {
                assertTrue(b.receiving().read(in, read).n() > 0);
                if (!move()) return false;
            }
            assertArrayEquals(data, read.array());
            b.sending().write(in, ByteBuffer.allocate(7), true);
            b.sending().write(b.streams().openStream(false), ByteBuffer.allocate(3), false);
            if (!move()) return false;
            a.receiving().stop(a.streams().acceptStream(false), 42);
            a.sending().reset(a.streams().openStream(false), 42);
            a.sendDatagram(null, 0, new byte[] {5});
            if (!move()) return false;
            assertArrayEquals(new byte[] {5}, b.datagrams().receive());
            a.shutdown(42, null);
            return move();
        }

        boolean flight(int from, byte[] bytes, int phase, Joins.PeerJoin peer) throws Exception {
            for (boolean write : new boolean[] {true, false}) {
                if (hit) return true;
                trace.add(new Step(second, from, bytes.length, write, true, false));
                if (!reached()) continue;
                if (cut.target == 0) {
                    pendingJoin = peer;
                    interrupt(second, false);
                    return !ends[0].isClosing() && !ends[1].isClosing();
                }
                if (cut.prefix > 0) {
                    int n = cut.prefix;
                    if (phase == 1) {
                        assertEquals(Joins.Step.MORE, ends[0].verifyReply(second, bytes, 0, n, now).status());
                    } else {
                        var error = assertThrows(SecureCarrierException.class, () -> {
                            if (phase == 0) Hello.parseExact(bytes, 0, n, STREAM);
                            else peer.readConfirm(bytes, 0, n);
                        });
                        assertEquals(SecureCarrierException.Kind.INCOMPLETE, error.kind());
                    }
                }
                if (peer != null) ends[1].unconfirmedEnded(peer);
                interrupt(second, false);
                return false;
            }
            return true;
        }

        boolean join() throws Exception {
            var a = ends[0];
            var b = ends[1];
            second = a.addPipe(Joins.JoinOptions.builder().dir(2).in(INFO).out(INFO).mode(Mode.TRUSTED).build());
            assertNull(a.waitPeerAttached(second, joined));
            assertEquals("hello", a.joinPrepare(second, now));
            byte[] hello = a.joinHello(second, STREAM, NONE, 0, now);
            if (!flight(0, hello, 0, null)) return false;
            var peer = b.openHello(Hello.parseExact(hello, 0, hello.length, STREAM), STREAM, null).join();
            var carrier = new Joins.JoinCarrier(true, true, INFO, INFO, false);
            byte[] reply = b.claimHello(peer, carrier, NONE, 0, hello.length, now + SETUP).reply();
            if (!flight(1, reply, 1, peer)) return false;
            assertEquals(Joins.Step.PROVEN, a.verifyReply(second, reply, 0, reply.length, now).status());
            byte[] confirm = a.joinFinish(second, NONE, 0, now).confirm();
            if (!flight(0, confirm, 2, peer)) return false;
            assertEquals(confirm.length, peer.readConfirm(confirm, 0, confirm.length));
            assertEquals(Joins.JoinResult.ACCEPTED, b.confirmJoin(peer).result());
            return true;
        }

        void run(Script script) throws Exception {
            if (reached()) {
                interrupt(0, false);
                return;
            }
            if (!move()) return;
            var a = ends[0];
            var b = ends[1];
            exhaustive = false;
            switch (script) {
                case TRAFFIC -> { if (!traffic()) return; }
                case PEER -> {
                    b.sending().write(b.streams().openStream(false), ByteBuffer.wrap(new byte[] {7}), true);
                    if (!move()) return;
                }
                case MULTI, RESUME -> {
                    if (script == Script.RESUME) {
                        for (var s : ends) s.pipeEnded(0, 0, false, false, new IOException("lost"), now);
                    }
                    joining = true;
                    if (!join()) return;
                    joining = false;
                    if (hit) {
                        survive();
                        settle();
                        return;
                    }
                    if (!move()) return;
                    transferring = true;
                    original = new byte[16384];
                    new Random(33).nextBytes(original);
                    var stream = a.streams().openStream(true);
                    for (int offset = 0; offset < original.length; offset += 8192) {
                        if (offset > 0 && script == Script.MULTI) a.setPipe(0, Tiers.PipeSettings.builder().sendStandby(true).build());
                        unfinished = offset == 0 ? stream : null;
                        assertEquals(8192, a.sending().write(stream, ByteBuffer.wrap(original, offset, 8192), offset > 0));
                        if (!move()) return;
                    }
                    transferring = false;
                    if (script == Script.MULTI) {
                        a.removePipe(second, true);
                        if (!move()) return;
                    }
                }
                case ABORT -> a.sending().write(a.streams().openStream(true), ByteBuffer.allocate(7), false);
                case TOGETHER -> { }
                case DISABLED -> throw new AssertionError(script);
            }
            exhaustive = true;
            if (script == Script.ABORT) a.closeBounded(code, null, Session.closeLimit, now);
            else if (script != Script.PEER) a.close(code, null);
            if (script == Script.PEER || script == Script.TOGETHER) b.close(code, null);
            if (!move()) return;
            if (script == Script.PEER) {
                var in = a.streams().acceptStream(false);
                assertNotNull(in);
                var got = ByteBuffer.allocate(1);
                assertTrue(a.receiving().read(in, got).fin());
                assertEquals(7, got.get(0));
            }
            // Drain the ACK wait before checking the terminal path. Activity
            // during the lossless prefix happened at time zero.
            for (int i = 0; i < 4; i++) {
                advance(now + SETUP);
                if (hit) return;
            }
            settle();
        }
    }

    @Test void lossBeforeAcknowledgementClearsRetainedBytes() throws Exception {
        var replay = new Replay(Script.MULTI, new Cut(-1, 0, 0, Fault.EOF, -1));
        replay.move();
        var client = replay.ends[0];
        var stream = client.streams().openStream(true);
        assertEquals(8192, client.sending().write(stream, ByteBuffer.allocate(8192), true));
        assertTrue(client.pollTransmit(0, 0, replay.batch, Session.DEFAULT_BATCH, replay.now));
        client.writeDone(replay.batch, null, replay.now);
        assertEquals(8192, client.statsSnapshot().gauges().retained());
        replay.interrupt(0, false);
        assertEquals(0, client.statsSnapshot().gauges().retained());
    }

    @Test void disabledTimers() throws Exception {
        for (var fault : new Fault[] {Fault.RESET, Fault.EOF, Fault.BLOCK, Fault.SINK}) {
            var replay = new Replay(Script.DISABLED, new Cut(-1, 0, 0, fault, -1));
            replay.move();
            replay.hit = true;
            replay.advance(3600 * SECOND);
            for (var s : replay.ends) {
                assertEquals(SessionState.ACTIVE, s.state(), fault::name);
                if (fault == Fault.RESET || fault == Fault.EOF) {
                    s.pipeEnded(0, 0, fault == Fault.EOF, false, fault == Fault.EOF ? null : new IOException("reset"), replay.now);
                    assertEquals(SessionError.Kind.PIPES_LOST, s.error().kind());
                } else {
                    s.close(42, null);
                }
            }
            replay.move();
            replay.advance(replay.now + Session.closeLimit);
            replay.advance(replay.now + Session.MAX_LINGER);
            replay.releaseWrites();
            for (var s : replay.ends) {
                assertEquals(SessionState.CLOSED, s.state());
                assertEquals(0, s.sharedBudget().used());
                assertEquals(Time.NEVER, DeadlineFixture.next(s));
            }
        }
    }

    @Test void everyCarrierStep() throws Exception {
        for (var script : Script.values()) {
            if (script == Script.DISABLED) continue;
            var baseline = new Replay(script, null);
            baseline.run(script);
            var steps = baseline.trace;
            if (script == Script.MULTI) {
                for (long pipe : baseline.pipes()) {
                    assertTrue(steps.stream().anyMatch(s -> s.transferring && s.write && s.from == 0
                            && s.pipe == pipe && s.bytes >= 8192), steps::toString);
                }
            }
            int firstJoin = 1;
            while (firstJoin <= steps.size() && steps.get(firstJoin - 1).pipe == 0) firstJoin++;
            int cases = 0;
            for (int at = 0; at <= steps.size(); at++) {
                Step step = at == 0 ? null : steps.get(at - 1);
                for (int from = 0; from < 2; from++) {
                    int prefixes = step != null && step.write && step.from == from
                            ? step.exhaustive ? step.bytes : Math.min(2, step.bytes) : 1;
                    for (int prefix = 0; prefix < prefixes; prefix++) {
                        for (Fault fault : Fault.values()) {
                            for (long target : new long[] {-1, 0, baseline.second}) {
                                if (target >= 0 && (script != Script.MULTI || at < firstJoin
                                        || (prefix > 0 && target != step.pipe))) continue;
                                var cut = new Cut(at, from, prefix, fault, target);
                                try {
                                    var replay = new Replay(script, cut);
                                    replay.run(script);
                                    assertTrue(replay.hit);
                                    assertEquals(steps.subList(0, at), replay.trace);
                                } catch (Exception | AssertionError e) {
                                    throw new AssertionError("Java " + script + " " + cut, e);
                                }
                                cases++;
                            }
                        }
                    }
                }
            }
            System.out.printf("Java %s steps=%d cuts=%d%n", script, steps.size(), cases);
        }
    }

    @Test void cutDrainLimit() throws Exception {
        String what = "Java multi step=remove pipe=1 outbound block";
        var r = new Replay(Script.MULTI, null);
        assertTrue(r.move() && r.join() && r.move());
        var s = r.ends[0];
        var p = s.pipes().get(r.second);
        s.removePipe(r.second, true);
        long deadline = s.now() + s.mp().health.tFail(p);
        s.mp().health.pipeTimers(deadline - 1, true);
        assertEquals(Attach.OUT_DRAINING, p.mp().out(), what);
        s.mp().health.pipeTimers(deadline, true);
        assertEquals(Attach.OUT_FAILED, p.mp().out(), what);
        assertNull(s.error(), what);
    }

    @Test void mixedCloseHandoff() throws Exception {
        for (boolean queued : new boolean[] {false, true}) {
            String what = "Java MULTI step=close pipe=1 direction=out block queued=" + queued;
            var r = new Replay(Script.MULTI, null);
            assertTrue(r.move() && r.join() && r.move());
            var s = r.ends[0];
            for (long id : r.pipes()) {
                var pipe = s.pipes().get(id);
                pipe.mp().rtt().initial(700 * Time.MILLISECOND);
                ((PathSession) s.path()).health.refreshSilence(pipe);
            }
            assertEquals(2 * SECOND, s.lingerTimeout());
            s.close(42, null);
            assertTrue(s.pollTransmit(0, 0, r.batch, Session.DEFAULT_BATCH, 0), what);
            s.writeDone(r.batch, null, 0);
            s.outputShut(0, 0, 0);
            if (queued) assertTrue(s.pollTransmit(r.second, 0, r.batch, Session.DEFAULT_BATCH, 0), what);
            s.handleTimeout(SECOND - 1);
            assertFalse(s.closeHandedOff(), what);
            s.handleTimeout(SECOND);
            assertEquals(SessionState.CLOSING, s.state(), what);
            assertTrue(s.closeHandedOff(), what);
            var actions = new ArrayList<Action>();
            s.outbox().takeActions(actions);
            assertTrue(actions.contains(new Action(Action.Kind.ABORT, r.second, 0, Action.DIR_BIDI)), what);
            assertFalse(actions.contains(new Action(Action.Kind.ABORT, 0, 0, Action.DIR_BIDI)), what);
            if (queued) s.writeDone(r.batch, new IOException("aborted"), SECOND);
            s.handleTimeout(3 * SECOND - 1);
            assertEquals(SessionState.CLOSING, s.state(), what);
            s.handleTimeout(3 * SECOND);
            assertEquals(SessionState.CLOSED, s.state(), what);
            assertEquals(42, s.error().code(), what);
            assertEquals(Time.NEVER, DeadlineFixture.next(s), what);
        }
    }

    @Test void deadlineDuringBootstrapAttachment() {
        String what = "Java Establish step=Finish pipe=0 inbound timeout";
        for (long at : new long[] {SETUP - 1, SETUP}) {
            var responder = CoreConfig.Role.RESPONDER;
            var s = new Session(CoreConfig.builder().role(responder).transportRole(responder)
                    .handshakeTimeout(SETUP).build(), 0);
            var admission = s.admitHandshake(HandshakeReceipts.NONE, OfferReceipt.carried(32), 0);
            s.setNow(at);
            s.attachBootstrap(INFO, INFO, admission);
            var workspace = new io.zmux.internal.buffer.WriteWorkspace();
            s.attachHistory(0, 0, workspace);
            if (at < SETUP) {
                assertEquals(SessionState.ESTABLISHING, s.state(), what);
                assertFalse(workspace.available(), what);
                s.handleTimeout(SETUP);
            }
            assertEquals(SessionState.CLOSED, s.state(), what);
            assertEquals(SessionError.Kind.HANDSHAKE_TIMEOUT, s.error().kind(), what);
            assertTrue(workspace.drain().toCompletableFuture().isDone(), what);
        }
    }

    @Test void cutLaneZeroHandoff() throws Exception {
        String what = "Java lanes step=close pipe=0 outbound block";
        var r = new Replay(Script.TRAFFIC, null);
        assertTrue(r.move());
        var s = r.ends[0];
        var out = s.pipes().get(0).out();
        out.add(new Pipe.OutLane(1, out.lane(0).st.info(), true));
        s.close(42, null);
        s.handleTimeout(SECOND - 1);
        assertEquals(SessionState.CLOSING, s.state(), what);
        assertFalse(s.closeHandedOff(), what);
        s.handleTimeout(SECOND);
        assertEquals(SessionState.CLOSED, s.state(), what);
        assertEquals(Time.NEVER, DeadlineFixture.next(s), what);
    }
}
