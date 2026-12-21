package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.HandshakeCost;
import io.zmux.carrier.MemoryPipe;
import io.zmux.internal.core.HandshakePayer;
import io.zmux.shaping.ShapingLimits;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** A carrier with a handshake of its own joins a session: each end funds what it wrote, once the attachment exists. */
@Timeout(60)
class HandshakePaymentJoinTest {
    private static HandshakeCost paid(int extra) {
        var payer = new HandshakePayer(TestBudgets.handshake(2000), ShapingLimits.defaults());
        payer.allowance(null);
        payer.pay(null, extra, extra, 0);
        payer.written(System.nanoTime(), 100 + extra);
        return payer.receipts();
    }

    private static long consumed(ZmuxSession s) { return TestBudgets.account(s.shaping().stats(), "handshake").consumedBytes(); }

    private static ZmuxConfig config(EventLoops loops, long balance) {
        return SessionTestSupport.configBuilder(loops, 4)
                .shaping(ShapingConfig.builder().budget(() -> TestBudgets.handshake(balance)).handshakeShaper(view -> null).build()).build();
    }

    @Test void bothEndsFundTheHandshakeOfAJoinedCarrier() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(config(loops, 1000))) {
            var io = MemoryPipe.pair(Framing.BYTE_STREAM);
            fixture.listener.adapter().handle(io[1].withCapabilities(caps -> caps.handshakeCost(paid(700))), JoinHint.inBand(TestAddr.peer("join")));
            fixture.client.addPipe(io[0].withCapabilities(caps -> caps.handshakeCost(paid(1000))), PipeOptions.defaults());
            SessionTestSupport.await(fixture.client, () -> consumed(fixture.client) == 1000);
            SessionTestSupport.await(fixture.server, () -> consumed(fixture.server) == 700);
        }
    }

    @Test void aFailedOrUnfundedJoinSpendsNothing() throws Exception {
        try (var loops = EventLoops.create(2); var fixture = new SessionTestSupport.Fixture(config(loops, 1000))) {
            var dead = MemoryPipe.pair(Framing.BYTE_STREAM);
            dead[1].writer().close();
            dead[1].reader().close();
            assertThrows(Exception.class, () -> fixture.client.addPipe(dead[0].withCapabilities(caps -> caps.handshakeCost(paid(1000))), PipeOptions.defaults()));
            var short0 = MemoryPipe.pair(Framing.BYTE_STREAM);
            assertThrows(Exception.class, () -> fixture.client.addPipe(short0[0].withCapabilities(caps -> caps.handshakeCost(paid(1001))), PipeOptions.defaults()));
            var short1 = MemoryPipe.pair(Framing.BYTE_STREAM);
            fixture.listener.adapter().handle(short1[1].withCapabilities(caps -> caps.handshakeCost(paid(1001))), JoinHint.inBand(TestAddr.peer("join")));
            assertThrows(Exception.class, () -> fixture.client.addPipe(short1[0].withCapabilities(caps -> caps.handshakeCost(paid(10))),
                    PipeOptions.builder().build()));
            for (var session : new ZmuxSession[] {fixture.client, fixture.server}) {
                var account = TestBudgets.account(session.shaping().stats(), "handshake");
                assertEquals(0, account.consumedBytes());
                assertEquals(0, account.reservedBytes());
                assertEquals(1000, account.left().orElseThrow());
                assertEquals(1, session.pipes().size());
            }
            assertEquals(1, fixture.listener.stats().rejected());
        }
    }
}
