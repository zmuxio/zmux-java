package io.zmux.internal.core;

import static io.zmux.carrier.HandshakeShaper.UnitPlan.NONE;
import static io.zmux.internal.join.Framing.STREAM;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.TestBudgets;
import io.zmux.internal.join.Hello;
import io.zmux.internal.join.Mode;
import io.zmux.shaping.Account;
import io.zmux.shaping.AccountStats;
import io.zmux.shaping.Capability;
import io.zmux.shaping.Effects;
import io.zmux.shaping.Event;
import io.zmux.shaping.RecordCursor;
import io.zmux.shaping.RecordPlan;
import io.zmux.shaping.Shaper;
import io.zmux.shaping.ShapingBudget;
import io.zmux.shaping.ShapingLimits;
import io.zmux.shaping.UnitClass;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What a carrier paid before its session: the same accounts pay the same bytes again, all of them or none. */
@Timeout(30)
class HandshakePaymentTest {
    private static final CarrierInfo INFO = new CarrierInfo(Framing.BYTES, false, true, false, true);

    /** One message of ordinary bytes with the padding extra, paid under the default charge of budget. */
    static HandshakeReceipts paid(ShapingBudget budget, long dispatchNanoTime, int ordinary, int extra) {
        var payer = new HandshakePayer(budget, ShapingLimits.defaults());
        pay(payer, dispatchNanoTime, ordinary, extra);
        return payer.receipts();
    }

    private static void pay(HandshakePayer payer, long dispatchNanoTime, int ordinary, int extra) {
        assertTrue(payer.allowance(null) >= extra);
        payer.pay(null, extra, extra, 0);
        payer.written(dispatchNanoTime, ordinary + extra);
    }

    private static Account direction(long bytes) { return Account.balance(Account.Scope.DIRECTION, bytes, bytes, 0, 0); }

    private static Account pipe(long bytes) { return Account.balance(Account.Scope.PIPE, bytes, bytes, 0, 0); }

    private static ShapingBudget budget(Map<String, Account> accounts, List<List<String>> chains) {
        return new ShapingBudget(Duration.ofMillis(2), true, accounts, Map.of("h", chains), Map.of(UnitClass.HANDSHAKE, "h"));
    }

    private static Session session(ShapingBudget budget) { return new Session(CoreConfig.builder().shapingBudget(budget).build(), 0); }

    private static AccountStats account(Session s, String name) { return TestBudgets.account(s.shapingStats(), name); }

    /** Attaches pipe 0 with what its carrier paid; false when it is not admitted. */
    private static boolean attach(Session s, HandshakeReceipts receipts, OfferReceipt offer) {
        var admitted = s.admitHandshake(receipts, offer, 0);
        if (admitted == null) return false;
        s.attachBootstrap(INFO, INFO, admitted);
        return true;
    }

    /** Two messages that a paid 20 bytes of and b, the next of its chain, the other 100. */
    private static HandshakeReceipts split() {
        var payer = new HandshakePayer(budget(Map.of("a", direction(20), "b", pipe(100)), List.of(List.of("a", "b"))), ShapingLimits.defaults());
        pay(payer, 0, 500, 10);
        pay(payer, 0, 500, 110);
        assertEquals(0, payer.allowance(null));
        return payer.receipts();
    }

    @Test void theAccountsThatPaidPayTheSameBytes() {
        var s = session(budget(Map.of("a", direction(1000), "b", pipe(100)), List.of(List.of("a", "b"))));
        assertTrue(attach(s, split(), OfferReceipt.NONE));
        assertEquals(20, account(s, "a").consumedBytes(), "a larger balance takes no more");
        assertEquals(100, account(s, "a").shortBytes());
        assertEquals(100, account(s, "b").consumedBytes());
        assertEquals(980, account(s, "a").left().orElseThrow());
    }

    @Test void anotherDefinitionOfTheChargeRefusesThePayment() {
        var a = direction(1000);
        var b = pipe(1000);
        var chain = List.of(List.of("a", "b"));
        var accounts = Map.of("a", a, "b", b);
        for (var changed : List.of(
                budget(accounts, List.of(List.of("b", "a"))),
                budget(accounts, List.of(List.of("a"), List.of("b"))),
                budget(accounts, List.of(List.of("a"))),
                budget(Map.of("a", a, "b", b, "c", a), List.of(List.of("a", "b", "c"))),
                budget(Map.of("c", a, "b", b), List.of(List.of("c", "b"))),
                budget(Map.of("a", pipe(1000), "b", b), chain),
                budget(Map.of("a", Account.window(Account.Scope.DIRECTION, 10, 0, 1000), "b", b), chain),
                ShapingBudget.LIGHTWEIGHT)) {
            var s = session(changed);
            assertFalse(attach(s, split(), OfferReceipt.NONE), changed.toString());
            s.shapingStats().accounts().values().forEach(stats -> assertEquals(0, stats.reservedBytes() + stats.consumedBytes()));
            assertTrue(attach(s, HandshakeReceipts.NONE, OfferReceipt.NONE));
        }
        // The definition that paid, with other balances.
        assertTrue(attach(session(budget(accounts, chain)), split(), OfferReceipt.NONE));
    }

    /** Where one account falls short another is not asked, and nothing of the messages before it is kept. */
    @Test void aShortAccountRefusesTheWholeHandshake() {
        var s = session(budget(Map.of("a", direction(1000), "b", pipe(99)), List.of(List.of("a", "b"))));
        assertFalse(attach(s, split(), OfferReceipt.NONE));
        assertEquals(1000, account(s, "a").left().orElseThrow());
        assertEquals(0, account(s, "a").reservedBytes());
        assertEquals(0, account(s, "a").shortBytes());
        var b = account(s, "b");
        assertEquals(0, b.creditedBytes() + b.voidBytes() + b.reservedBytes() + b.consumedBytes(), "the attachment never was");
    }

    @Test void anotherDefaultChargeDoesNotRedirectAPayment() {
        var receipts = paid(ShapingBudget.LIGHTWEIGHT, 0, 100, 40);
        var accounts = Map.of("handshake", Account.open(Account.Scope.DIRECTION), "other", direction(1000));
        var charges = Map.of("handshake", List.of(List.of("handshake")), "other", List.of(List.of("other")));
        var s = session(new ShapingBudget(Duration.ofMillis(2), true, accounts, charges, Map.of(UnitClass.HANDSHAKE, "other")));
        assertTrue(attach(s, receipts, OfferReceipt.NONE));
        assertEquals(40, account(s, "handshake").consumedBytes());
        assertEquals(0, account(s, "other").consumedBytes());
        var without = session(new ShapingBudget(Duration.ofMillis(2), true, accounts, Map.of("other", List.of(List.of("other"))),
                Map.of(UnitClass.HANDSHAKE, "other")));
        assertFalse(attach(without, receipts, OfferReceipt.NONE));
    }

    /** The ordinary bytes of a message widen no window before the attachment takes every message over. */
    @Test void anEarlierMessageDoesNotRaiseTheAllowanceOfTheNext() {
        var budget = budget(Map.of("w", Account.window(Account.Scope.DIRECTION, 10, 1_000_000, 100)), List.of(List.of("w")));
        var payer = new HandshakePayer(budget, ShapingLimits.defaults());
        assertEquals(100, payer.allowance(null));
        pay(payer, 0, 20_000, 60);
        assertEquals(40, payer.allowance(null));
        assertThrows(IllegalStateException.class, () -> payer.pay(null, 41, 41, 0));
        pay(payer, 0, 20_000, 40);
        var s = session(budget);
        assertTrue(attach(s, payer.receipts(), OfferReceipt.NONE));
        assertEquals(40_000, account(s, "w").baselineBytes().orElseThrow());
        assertEquals(100, account(s, "w").consumedBytes());
    }

    @Test void theLimitsOfTheSessionBindWhatWasPaidElsewhere() {
        var receipts = paid(ShapingBudget.LIGHTWEIGHT, 0, 100, 40);
        for (long cap : new long[] {39, 40}) {
            var s = session(ShapingBudget.LIGHTWEIGHT);
            s.setShapingLimits(ShapingLimits.defaults().withRequired("cap", direction(cap), UnitClass.HANDSHAKE));
            assertEquals(cap == 40, attach(s, receipts, OfferReceipt.NONE));
            assertEquals(cap == 40 ? 0 : cap, s.shapingStats().localAccounts().get("cap").left().orElseThrow());
        }
        var unpadded = session(ShapingBudget.LIGHTWEIGHT);
        unpadded.setShapingLimits(ShapingLimits.defaults().withPadding(false));
        assertFalse(attach(unpadded, receipts, OfferReceipt.NONE));
        assertTrue(attach(unpadded, paid(ShapingBudget.LIGHTWEIGHT, 0, 100, 0), OfferReceipt.NONE));
    }

    /** Plans every record to at least 400 bytes after delay. */
    private record Padded(Duration delay) implements Shaper {
        @Override public Set<Capability> capabilities() { return Set.of(Capability.PLAN); }
        @Override public RecordCursor beginRecords() {
            return view -> new RecordPlan().padTo(400).delayNanos(delay.toNanos());
        }
        @Override public void onEvent(Event event, Effects effects) { /* The plan never changes. */ }
    }

    /** The receipt of parameters that a listener wrote at the time their delay ended, the writer polled late. */
    private static OfferReceipt offered(CoreConfig cfg, Duration delay) {
        var w = new OfferWriter(cfg.toBuilder().shaper(pipe -> new Padded(delay)).build(), INFO, HandshakeReceipts.NONE, OfferReceipt.NONE, 0, 0);
        var b = new Batch();
        long now = 0;
        if (!delay.isZero()) {
            assertFalse(w.poll(b, now));
            assertEquals(delay.toNanos(), w.nextTimeout());
            now = 5 * delay.toNanos();
        }
        assertTrue(w.poll(b, now));
        assertEquals(400, b.bytes());
        w.written(b, b.bytes(), null, now);
        var receipt = w.receipt();
        w.discard();
        assertEquals(OfferWriter.encode(cfg.local(), false).length, receipt.ordinary(), "the Size growth is padding");
        assertEquals(400, receipt.ordinary() + receipt.extra());
        assertEquals(delay.toNanos(), receipt.delay(), "a late timer is no shaping delay");
        assertEquals(now, receipt.dispatchedAt());
        return receipt;
    }

    @Test void theOfferedParametersAreTakenOverWithTheHandshake() {
        var cfg = CoreConfig.builder().role(CoreConfig.Role.RESPONDER).transportRole(CoreConfig.Role.RESPONDER).build();
        var offer = offered(cfg, Duration.ofMillis(1));
        var receipts = paid(ShapingBudget.LIGHTWEIGHT, 0, 100, 40);
        // The record alone does not fit, which takes the handshake with it.
        var tight = session(TestBudgets.window(10, 0, offer.extra() - 1, Duration.ofMillis(2)));
        assertFalse(attach(tight, receipts, offer));
        assertEquals(0, account(tight, "handshake").reservedBytes() + account(tight, "handshake").consumedBytes());
        assertEquals(0, account(tight, "ongoing").baselineBytes().orElseThrow());
        var quick = session(TestBudgets.window(10, 0, 540, Duration.ofNanos(999_000)));
        assertFalse(attach(quick, receipts, offer), "the delay exceeds the bound of the session");

        var s = session(ShapingBudget.LIGHTWEIGHT);
        assertTrue(attach(s, receipts, offer));
        assertEquals(40, account(s, "handshake").consumedBytes());
        assertEquals(offer.extra(), account(s, "ongoing").consumedBytes());
        assertEquals(100 + offer.ordinary(), account(s, "ongoing").baselineBytes().orElseThrow());
        assertEquals(540, s.pipes().get(0).wireObservation().proved());
    }

    /** Parameters inside a message are that message's bytes. */
    @Test void carriedParametersAreNotCountedAgain() {
        var s = session(ShapingBudget.LIGHTWEIGHT);
        assertTrue(attach(s, paid(ShapingBudget.LIGHTWEIGHT, 0, 100, 40), OfferReceipt.carried(60)));
        assertEquals(100, account(s, "ongoing").baselineBytes().orElseThrow());
        assertEquals(140, s.pipes().get(0).wireObservation().proved());
    }

    private static Joins.PeerJoin hello(Session a, Session b) throws Exception {
        long id = a.addPipe(Joins.JoinOptions.builder().dir(2).in(INFO).out(INFO).mode(Mode.BOUND).binding(new byte[32]).build());
        assertNotNull(a.joinPrepare(id, 0));
        byte[] hello = a.joinHello(id, STREAM, NONE, 0, 0);
        var opened = b.openHello(Hello.parseExact(hello, 0, hello.length, STREAM), STREAM, new byte[32]);
        assertEquals(Joins.JoinResult.ACCEPTED, opened.result());
        return opened.join();
    }

    private static Joins.Claimed claim(Session b, Joins.PeerJoin join) {
        return b.claimHello(join, new Joins.JoinCarrier(true, true, INFO, INFO, false), NONE, 0, 4000, Time.NEVER);
    }

    /** A peer's Join holds what its carrier paid until it is confirmed: the attachment takes it, and no other end does. */
    @Test void aJoinTakesThePaymentOnlyOnceConfirmed() throws Exception {
        Session[] ends = CounterSemanticsTest.establishedPair(c -> c.local().locator = new byte[] {1});
        Session a = ends[0], b = ends[1];
        var offer = offered(CoreConfig.builder().build(), Duration.ZERO);
        var receipts = paid(TestBudgets.handshake(100), 0, 100, 40);
        b.setShaper(null, TestBudgets.handshake(60));
        long baseline = account(b, "ongoing").baselineBytes().orElseThrow(), earned = b.shapingStats().earnedBytes();

        var failed = hello(a, b);
        assertTrue(b.admitHandshake(failed, receipts, offer, 0));
        assertEquals(Joins.JoinResult.ACCEPTED, claim(b, failed).result());
        assertEquals(40, account(b, "handshake").reservedBytes());
        assertEquals(offer.extra(), account(b, "ongoing").reservedBytes());
        var second = hello(a, b);
        assertFalse(b.admitHandshake(second, receipts, offer, 0), "the first Join still holds the balance");
        assertEquals(offer.extra(), account(b, "ongoing").reservedBytes());
        b.unconfirmedEnded(failed);
        assertEquals(60, account(b, "handshake").left().orElseThrow());
        assertEquals(0, account(b, "handshake").consumedBytes());
        assertEquals(0, account(b, "ongoing").reservedBytes());
        assertEquals(baseline, account(b, "ongoing").baselineBytes().orElseThrow());

        assertTrue(b.admitHandshake(second, receipts, offer, 0));
        assertEquals(Joins.JoinResult.ACCEPTED, claim(b, second).result());
        assertEquals(0, account(b, "handshake").consumedBytes());
        assertEquals(Joins.JoinResult.ACCEPTED, b.confirmJoin(second).result());
        assertEquals(40, account(b, "handshake").consumedBytes());
        assertEquals(offer.extra(), account(b, "ongoing").consumedBytes());
        assertEquals(baseline + 100 + offer.ordinary(), account(b, "ongoing").baselineBytes().orElseThrow());
        assertEquals(540, b.pipes().get(second.pipe().id()).wireObservation().proved());
        assertEquals(earned, b.shapingStats().earnedBytes(), "a Join applies no parameters");
    }
}
