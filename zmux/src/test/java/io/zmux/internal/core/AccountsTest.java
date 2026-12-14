package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.HandshakeCost;
import io.zmux.shaping.Account;
import io.zmux.shaping.ShapingBudget;
import io.zmux.shaping.ShapingLimits;
import io.zmux.shaping.UnitClass;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The payment and bookkeeping rules of {@link Accounts} that the shared vectors do not reach. */
@Timeout(30)
class AccountsTest {
    private long now;
    private final Accounts accounts = new Accounts(() -> now);

    private static ShapingBudget budget(Map<String, Account> accounts) {
        var all = new LinkedHashMap<>(ShapingBudget.LIGHTWEIGHT.accounts());
        all.putAll(accounts);
        var charges = new LinkedHashMap<>(ShapingBudget.LIGHTWEIGHT.charges());
        for (String name : accounts.keySet()) charges.put(name, List.of(List.of(name)));
        return new ShapingBudget(Duration.ofMillis(2), true, all, charges, ShapingBudget.LIGHTWEIGHT.defaults());
    }

    private static Account balance(long bytes) { return Account.balance(Account.Scope.DIRECTION, bytes, bytes, 0, 0); }

    /** A late or repeated receipt names a payment that was settled and handed to another unit: it changes nothing. */
    @Test void aReceiptThatOutlivedItsPaymentReachesNoOtherUnit() {
        accounts.install(budget(Map.of("a", balance(100))), ShapingLimits.defaults());
        var chains = accounts.chains("a", UnitClass.RECORD);
        long first = accounts.open(null);
        assertEquals(10, accounts.admit(first, chains, 10, true, 0, 0));
        accounts.commit(first);
        accounts.settle(first, 0, 10, false);
        long second = accounts.open(null);
        assertNotEquals(first, second);
        assertEquals(20, accounts.admit(second, chains, 20, true, 0, 0));
        accounts.commit(second);
        // The first payment's object now serves the second unit; its old handle names nothing.
        accounts.settle(first, 0, 0, false);
        accounts.progress(first, 5, 0);
        assertEquals(0, accounts.amount(first));
        assertEquals(20, accounts.amount(second));
        accounts.progress(second, 0, 5);
        accounts.settle(second, 0, 0, false);
        var a = accounts.stats(false).get("a");
        assertEquals(15, a.consumedBytes());
        assertEquals(0, a.reservedBytes());
        assertEquals(85, a.left().orElseThrow());
        assertThrows(IllegalStateException.class, () -> accounts.commit(first));
    }

    /** A receipt that proves more than the payment holds is refused before it changes anything. */
    @Test void anInvalidReceiptChangesNothing() {
        accounts.install(budget(Map.of("a", balance(100))), ShapingLimits.defaults());
        long payment = accounts.open(null);
        accounts.admit(payment, accounts.chains("a", UnitClass.RECORD), 10, true, 0, 0);
        accounts.commit(payment);
        assertThrows(IllegalStateException.class, () -> accounts.progress(payment, 0, 11));
        var a = accounts.stats(false).get("a");
        assertEquals(0, a.consumedBytes());
        assertEquals(10, a.reservedBytes());
        accounts.settle(payment, 0, 10, false);
        assertEquals(10, accounts.stats(false).get("a").consumedBytes());
    }

    /** Units of one dispatch settle in the order of their keys, whatever order they were admitted in. */
    @Test void unitsSettleInTheOrderOfTheirKeys() {
        accounts.install(budget(Map.of("a", balance(100), "b", balance(100))), ShapingLimits.defaults());
        long payment = accounts.open(null);
        accounts.admit(payment, accounts.chains("b", UnitClass.RECORD), 10, true, 1, 0);
        accounts.admit(payment, accounts.chains("a", UnitClass.RECORD), 10, true, 0, 0);
        accounts.commit(payment);
        accounts.settle(payment, 0, 15, false);
        var stats = accounts.stats(false);
        assertEquals(10, stats.get("a").consumedBytes());
        assertEquals(5, stats.get("b").consumedBytes());
        assertEquals(95, stats.get("b").left().orElseThrow());
    }

    /** Splitting a dispatch moves the units of its later writes, which then settle on their own. */
    @Test void aSplitMovesTheUnitsOfItsRecords() {
        accounts.install(budget(Map.of("a", balance(100))), ShapingLimits.defaults());
        var chains = accounts.chains("a", UnitClass.RECORD);
        long whole = accounts.open(null);
        for (int record = 0; record < 3; record++) accounts.admit(whole, chains, 10 + record, true, record, 0);
        long tail = accounts.split(whole, 1, 3);
        assertEquals(10, accounts.amount(whole));
        assertEquals(23, accounts.amount(tail));
        accounts.commit(whole);
        accounts.settle(whole, 0, 10, false);
        accounts.commit(tail);
        accounts.settle(tail, 0, 11, false);
        var a = accounts.stats(false).get("a");
        assertEquals(21, a.consumedBytes());
        assertEquals(79, a.left().orElseThrow());
    }

    /** A discarded frozen account whose index serves a new one: the old one's parts in flight touch no reading of the new. */
    @Test void aReusedIndexKeepsTheReadingsOfItsNewAccount() {
        var defined = new LinkedHashMap<String, Account>();
        defined.put("old", balance(100));
        accounts.install(budget(defined), ShapingLimits.defaults());
        Accounts.Scope pipe = accounts.attach();
        long inFlight = accounts.open(pipe);
        accounts.admit(inFlight, accounts.chains("old", UnitClass.RECORD), 7, true, 0, 0);
        accounts.commit(inFlight);
        // Freeze "old" and enough others after it that it is discarded.
        for (int i = 0; i <= Accounts.MAX_FROZEN; i++) {
            accounts.install(budget(Map.of("f" + i, balance(1))), ShapingLimits.defaults());
        }
        accounts.install(budget(Map.of("fresh", balance(50))), ShapingLimits.defaults());
        accounts.settle(inFlight, 0, 7, false);
        var fresh = accounts.stats(pipe, false).get("fresh");
        assertEquals(0, fresh.consumedBytes());
        assertEquals(0, fresh.reservedBytes());
        assertNull(accounts.stats(false).get("old"));
    }

    /** A window reads its baseline from a running sum that the bins leaving it drop out of. */
    @Test void aWindowBaselineFollowsTheClock() {
        var window = Account.window(Account.Scope.DIRECTION, 3, 1_000_000, 0);
        accounts.install(budget(Map.of("w", window, "long", Account.window(Account.Scope.DIRECTION, 10, 1_000_000, 0))),
                ShapingLimits.defaults());
        for (int second = 0; second < 6; second++) {
            now = second * 1_000_000L;
            long payment = accounts.open(null);
            accounts.commit(payment);
            accounts.settle(payment, 100L << second, 0, false);
        }
        // At 5 s the 3 s window holds the bins of seconds 3 to 5, the 10 s window all six.
        assertEquals((100L << 3) + (100L << 4) + (100L << 5), accounts.stats(false).get("w").baselineBytes().orElseThrow());
        assertEquals(100L * 63, accounts.stats(false).get("long").baselineBytes().orElseThrow());
        now = 7_000_000;
        assertEquals(100L << 5, accounts.stats(false).get("w").baselineBytes().orElseThrow());
        now = 9_000_000;
        assertEquals(0, accounts.stats(false).get("w").baselineBytes().orElseThrow());
        assertEquals(100L * 63, accounts.stats(false).get("long").baselineBytes().orElseThrow());
    }

    @Test void aLongerWindowCannotReadProofFromDiscardedBins() {
        accounts.install(budget(Map.of("ongoing", Account.window(Account.Scope.DIRECTION, 2, 1_000_000, 0))),
                ShapingLimits.defaults());
        long early = accounts.open(null);
        accounts.commit(early);
        accounts.progress(early, 1000, 0);
        now = 5_000_000;
        accounts.install(budget(Map.of("ongoing", Account.window(Account.Scope.DIRECTION, 10, 1_000_000, 0))),
                ShapingLimits.defaults());
        accounts.settle(early, 100, 0, false);
        assertEquals(0, accounts.stats(false).get("ongoing").baselineBytes().orElseThrow());

        long current = accounts.open(null);
        accounts.commit(current);
        accounts.settle(current, 10, 0, false);
        assertEquals(10, accounts.stats(false).get("ongoing").baselineBytes().orElseThrow());
    }

    /** A frozen balance voids what comes back; the bytes that were never reserved can still expire. */
    @Test void aFrozenGatedBalanceVoidsTheReturnedPart() {
        var gated = budget(Map.of("g", balance(100).withGated(true)));
        accounts.install(gated, ShapingLimits.defaults());
        accounts.release(null, accounts.names().account("g"), 60, 10_000_000);
        long payment = accounts.open(null);
        assertEquals(20, accounts.admit(payment, accounts.chains("g", UnitClass.RECORD), 20, true, 0, 0));
        accounts.commit(payment);
        accounts.install(null, ShapingLimits.defaults());
        var g = accounts.stats(false).get("g");
        assertEquals(0, g.voidBytes());
        assertEquals(0, g.left().orElseThrow());
        accounts.settle(payment, 0, 5, false);
        accounts.install(gated, ShapingLimits.defaults());
        assertEquals(40, accounts.stats(false).get("g").left().orElseThrow());
        now = 20_000_000;
        g = accounts.stats(false).get("g");
        assertEquals(5, g.consumedBytes());
        assertEquals(15, g.voidBytes());
        assertEquals(40, g.expiredBytes());
        assertEquals(0, g.left().orElseThrow());
        assertEquals(40, g.balance().orElseThrow());
    }

    /** An ended attachment's gated balance voids what comes back to its tranches. */
    @Test void anEndedGatedBalanceVoidsTheReturnedPart() {
        accounts.install(budget(Map.of("g", Account.balance(Account.Scope.PIPE, 100, 100, 0, 0).withGated(true))),
                ShapingLimits.defaults());
        Accounts.Scope pipe = accounts.attach();
        accounts.release(pipe, accounts.names().account("g"), 60, 10_000_000);
        long payment = accounts.open(pipe);
        accounts.admit(payment, accounts.chains("g", UnitClass.RECORD), 20, true, 0, 0);
        accounts.commit(payment);
        pipe.end();
        accounts.settle(payment, 0, 0, false);
        now = 20_000_000;
        var g = accounts.stats(false).get("g");
        assertEquals(60, g.voidBytes(), "40 left in the balance, 20 brought back");
        assertEquals(40, g.expiredBytes());
    }

    @Test void aPreparedAttachmentContributesReadingsOnlyOnPublication() {
        accounts.install(budget(Map.of("h", Account.balance(Account.Scope.PIPE, 50, 50, 0, 0))), ShapingLimits.defaults());
        Accounts.Scope failed = accounts.prepareAttachment();
        long refused = accounts.open(failed);
        assertEquals(0, accounts.admit(refused, accounts.chains("h", UnitClass.HANDSHAKE), 60, true, 0, 0));
        accounts.release(refused);
        failed.end();
        var h = accounts.stats(false).get("h");
        assertEquals(0, h.creditedBytes());
        assertEquals(0, h.voidBytes());
        Accounts.Scope sent = accounts.prepareAttachment();
        long payment = accounts.open(sent);
        accounts.admit(payment, accounts.chains("h", UnitClass.HANDSHAKE), 10, true, 0, 0);
        assertEquals(0, accounts.stats(false).get("h").creditedBytes());
        sent.publish();
        accounts.commit(payment);
        accounts.settle(payment, 0, 10, false);
        sent.end();
        h = accounts.stats(false).get("h");
        assertEquals(50, h.creditedBytes());
        assertEquals(10, h.consumedBytes());
        assertEquals(40, h.voidBytes());
    }

    /** Handshake messages are admitted as one unit: when one does not fit, none holds anything. */
    @Test void handshakeMessagesAreAdmittedAsOne() {
        accounts.install(budget(Map.of("h", balance(50))), ShapingLimits.defaults());
        var first = new HandshakeCost.Unit(0, 0, 30, "h", 0);
        var exceeds = new HandshakeCost.Unit(0, 0, 30, "h", 0);
        assertNull(accounts.admitHandshake(null, List.of(first, exceeds), null));
        assertEquals(0, accounts.stats(false).get("h").reservedBytes());
        assertEquals(50, accounts.stats(false).get("h").left().orElseThrow());
        var fits = new HandshakeCost.Unit(0, 0, 20, "h", 0);
        long[] payments = accounts.admitHandshake(null, List.of(first, first, fits), null);
        assertNotNull(payments);
        assertEquals(30, accounts.amount(payments[0]));
        assertEquals(Accounts.NONE, payments[1]);
        assertEquals(20, accounts.amount(payments[2]));
    }

    @Test void aLocalAccountIsRequiredAtMostOnceForAClass() {
        var cap = balance(10);
        var limits = ShapingLimits.defaults().withRequired("cap", cap, UnitClass.RECORD);
        assertThrows(IllegalArgumentException.class, () -> limits.withRequired("cap", cap, UnitClass.RECORD, UnitClass.COVER));
        var both = limits.withRequired("cap", cap, UnitClass.COVER);
        assertEquals(2, both.require().size());
    }
}
