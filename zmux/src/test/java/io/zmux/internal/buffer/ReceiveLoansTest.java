package io.zmux.internal.buffer;

import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ReceiveLoansTest {
    @Test void repeatedTransfersOfOneRootChargeItsCapacityOnce() {
        long[] charged = new long[1];
        var budget = new ReceiveLoans.Budget() {
            @Override public boolean reserveLoan(long backing, long descriptor) { charged[0] += backing; return true; }
            @Override public void releaseLoan(long backing, long descriptor) { charged[0] -= backing; }
        };
        var root = new ReadBuf(ByteBuffer.allocate(4096), null);
        root.prepaid(new ReadBuf.Account() {
            @Override public Object domain() { return this; }
            @Override public boolean reserve(long bytes) { return true; }
            @Override public void release(long bytes) { }
        }, true);
        var loans = new ReceiveLoans(root.capacity(), 4, budget, null);

        ReadBuf first = loans.transfer(root, false, lease -> true);
        ReadBuf second = loans.transfer(root, false, lease -> true);
        assertNotNull(first);
        assertNotNull(second);
        // The receive charge follows the root once; each transfer still counts for the instrumentation.
        assertEquals(root.capacity(), charged[0]);
        assertEquals(0, loans.bytes());
        assertEquals(2L * root.capacity(), loans.transferredBytes());

        first.unref();
        assertEquals(root.capacity(), charged[0]);
        second.unref();
        assertEquals(0, charged[0]);
        assertEquals(2L * root.capacity(), loans.transferredBytes());
        root.unref();
    }
}
