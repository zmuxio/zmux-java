package io.zmux.seal;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.HandshakeShaper;
import io.zmux.carrier.PipeIo;
import io.zmux.carrier.PipeWriter;
import io.zmux.internal.core.CoreConfig;
import io.zmux.internal.core.HandshakePayer;
import io.zmux.internal.core.OfferReceipt;
import io.zmux.internal.core.Session;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class EstablishProfileTest {
    @Test void theSelectedProfileBoundsEstablishBeforeWriting() throws Exception {
        byte[] scalar = new byte[StaticKey.KEY_LEN];
        java.util.Arrays.fill(scalar, (byte) 9); // any key but the all-zero one, which a server refuses
        try (var key = StaticKey.fromScalar(scalar)) {
            checkProfiles(key);
        }
    }

    /**
     * The handshake charge of the selected budget bounds what an Establish pads, over all of its messages; the
     * session takes the receipts as one unit and refuses the attachment when its accounts cannot pay them all.
     */
    @Test void aBalanceBoundsEstablishPaddingAndAttachmentTakesTheReceiptsWhole() throws Exception {
        var budget = io.zmux.TestBudgets.handshake(300);
        var limits = io.zmux.shaping.ShapingLimits.defaults();
        var carrier = PipeIo.of(new io.zmux.carrier.PipeReader() {
            @Override public void start(Sink sink) {}
            @Override public void close() {}
        }, new PipeWriter() {
            @Override public void write(io.zmux.carrier.OutboundBatch batch, Completion completed) {
                completed.completed();
            }
            @Override public void close() {}
        });
        HandshakeShaper shaper = view -> new HandshakeShaper.UnitPlan(4000, 0, 0, null);
        var payer = new HandshakePayer(budget, limits);
        var writes = new HandshakeIo(carrier);
        int paid = 0;
        for (String message : List.of("hello", "finish")) {
            Seal.shape(shaper, payer, carrier, message, 128, 128, nanos -> { });
            int extra = payer.extra();
            assertTrue(extra <= 300 - paid, message + " pads " + extra + " after " + paid);
            paid += extra;
            writes.write(new byte[128 + extra]);
            payer.written(System.nanoTime(), 128 + extra);
        }
        assertTrue(paid > 0);
        var receipts = payer.receipts();

        var poorer = new Session(CoreConfig.builder().shapingBudget(io.zmux.TestBudgets.handshake(paid - 1)).build(), 0);
        assertNull(poorer.admitHandshake(receipts, OfferReceipt.NONE, System.nanoTime()));
        var stats = io.zmux.TestBudgets.account(poorer.shapingStats(), "handshake");
        assertEquals(0, stats.reservedBytes());
        assertEquals(paid - 1, stats.left().orElseThrow());

        var session = new Session(CoreConfig.builder().shapingBudget(budget).build(), 0);
        var admitted = session.admitHandshake(receipts, OfferReceipt.NONE, System.nanoTime());
        assertNotNull(admitted);
        assertEquals(paid, io.zmux.TestBudgets.account(session.shapingStats(), "handshake").reservedBytes());
        admitted.cancel();
        assertEquals(300, io.zmux.TestBudgets.left(session.shapingStats(), "handshake"));
    }

    private static void checkProfiles(StaticKey key) throws Exception {
        var gate = new Gate() {
            @Override public io.zmux.seal.Resolution resolve(byte[] handle, java.net.SocketAddress source) { return null; }
            @Override public Credential credential(byte[] handle, Profile profile, byte[] keyId, java.net.SocketAddress source) { return null; }
            @Override public Object commit(CommitRequest request, java.net.SocketAddress source) { return null; }
        };
        for (long micros : new long[] {500, 4000}) {
            var budget = io.zmux.TestBudgets.window(10, 50_000, 540, Duration.ofNanos(micros * 1000));
            var client = ClientConfig.builder().shapingBudget(budget).build();
            var server = ServerConfig.builder(gate).staticKey(key).shapingBudget(budget).build();
            var session = new Session(CoreConfig.builder()
                    .shapingBudget(budget.withInjection(false)).build(), 0);
            var carrier = PipeIo.of(PipeIo.NO_READER, new PipeWriter() {
                @Override public void write(io.zmux.carrier.OutboundBatch batch, Completion completed) {
                    completed.completed();
                }
                @Override public void close() {}
            });
            HandshakeShaper shaper = view -> new HandshakeShaper.UnitPlan(0, 0, 0, Duration.ofMillis(8));
            var clock = new AtomicLong();
            for (String message : List.of("hello", "reply", "finish")) {
                var limits = message.equals("reply") ? server.shapingLimits() : client.shapingLimits();
                var under = message.equals("reply") ? server.shapingBudget() : client.shapingBudget();
                var payer = new HandshakePayer(under, limits);
                long before = clock.get();
                Seal.shape(shaper, payer, carrier, message, 128, 128, clock::addAndGet);
                assertEquals(micros * 1000, clock.get() - before);
                payer.written(clock.get(), 128);
                assertEquals(clock.get() - before, payer.receipts().messages().getFirst().delayNanos());
                var admitted = session.admitHandshake(payer.receipts(), OfferReceipt.NONE, clock.get());
                assertNotNull(admitted);
                admitted.cancel();
            }
        }
    }
}
