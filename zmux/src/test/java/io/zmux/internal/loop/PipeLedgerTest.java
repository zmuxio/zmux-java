package io.zmux.internal.loop;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.AccountingPolicy;
import io.zmux.CarrierKind;
import io.zmux.PipeAccounting;
import io.zmux.carrier.CarrierHalfSource;
import io.zmux.internal.core.Action;
import java.util.ArrayList;
import org.junit.jupiter.api.Test;

class PipeLedgerTest {
    private static CarrierHalfSource source(int id) {
        return new CarrierHalfSource(Integer.toString(id), CarrierKind.RAW, "", "");
    }

    private static Transport carrier(CarrierHalfSource read, CarrierHalfSource write) {
        return new CarrierActionsTest.Carrier(null, Action.DIR_BIDI, null, 0) {
            @Override public CarrierHalfSource receiveSource() { return read; }
            @Override public CarrierHalfSource sendSource() { return write; }
        };
    }

    @Test void zeroBudgetKeepsEveryKnownSource() {
        var policy = new AccountingPolicy(true, 0, false);
        var ledger = new PipeLedger(0, policy);
        var expected = new ArrayList<CarrierHalfSource>();
        for (int i = 0; i < 24; i++) {
            var source = source(i);
            assertTrue(ledger.admits(carrier(null, source), Action.DIR_OUT));
            ledger.half(source, true).add(1, 1, 0, false);
            expected.add(source);
        }
        assertEquals(expected, ledger.snapshot().send().stream().map(PipeAccounting.Half::source).toList());
    }

    @Test void sourceBudgetAppliesWithOrWithoutStrictAttribution() {
        var first = source(1);
        var second = source(2);
        for (boolean strict : new boolean[] {false, true}) {
            var ledger = new PipeLedger(0, new AccountingPolicy(true, 1, strict));
            assertTrue(ledger.admits(carrier(first, first), Action.DIR_BIDI));
            assertFalse(ledger.admits(carrier(first, second), Action.DIR_BIDI));
            ledger.half(first, true).retire();
            assertTrue(ledger.admits(carrier(first, null), Action.DIR_IN));
            assertFalse(ledger.admits(carrier(second, null), Action.DIR_IN));
        }
    }

    @Test void anAuthenticationFailureIsACompleteRecordAttributedToTheFailure() {
        var ledger = new PipeLedger(0, new AccountingPolicy(true, 0, false));
        var half = ledger.half(source(1), false);
        half.add(10, 1, 0, false);
        half.authenticationFailed(40);
        half.retire();
        var totals = ledger.snapshot().receive().getFirst();
        assertEquals(50, totals.bytes());
        assertEquals(2, totals.records());
        assertEquals(1, totals.authenticationFailed());
        assertEquals(0, totals.partialBytes());
    }

    @Test void onlyStrictAccountingRejectsMissingSources() {
        var first = source(1);
        var carrier = carrier(null, first);
        var strict = new PipeLedger(0, new AccountingPolicy(true, 0, true));
        assertTrue(strict.admits(carrier, Action.DIR_OUT));
        assertFalse(strict.admits(carrier, Action.DIR_BIDI));
        var loose = new PipeLedger(0, new AccountingPolicy(true, 1, false));
        assertTrue(loose.admits(carrier, Action.DIR_BIDI));
        loose.half(null, false).add(7, 1, 0, false);
        assertNull(loose.snapshot().receive().getFirst().source());
        assertEquals(7, loose.snapshot().receive().getFirst().bytes());
    }
}
