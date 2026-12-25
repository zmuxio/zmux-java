package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.JoinTimeoutException;
import io.zmux.PipeAbortedException;
import io.zmux.PipeGoneException;
import java.io.IOException;
import org.junit.jupiter.api.Test;

/** The first of an error and an end by this endpoint is what a pipe reports. */
class PipeReceiptTest {
    private final PipeReceipt receipt = new PipeReceipt(1, null);
    private final IOException error = new IOException("carrier");

    private void check(Class<?> type, Throwable cause) {
        PipeGoneException gone = receipt.gone();
        assertEquals(type, gone.getClass());
        assertSame(cause, gone.getCause());
    }

    @Test void theFirstErrorStays() {
        receipt.fail(error);
        receipt.fail(new IOException("later"));
        check(PipeGoneException.class, error);
    }

    @Test void anAbortTakesNoLaterError() {
        receipt.abort();
        receipt.fail(error);
        check(PipeAbortedException.class, null);
    }

    @Test void aRemovalTakesNoLaterError() {
        receipt.remove();
        receipt.fail(error);
        check(PipeGoneException.class, null);
    }

    @Test void aJoinAtItsBoundKeepsTheTimeout() {
        var timeout = new JoinTimeoutException();
        receipt.fail(timeout);
        receipt.fail(error);
        check(PipeAbortedException.class, timeout);
    }
}
