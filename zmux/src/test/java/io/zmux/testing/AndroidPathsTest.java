package io.zmux.testing;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.zmux.internal.platform.ZmuxCrypto;
import io.zmux.internal.platform.ZmuxThreads;
import io.zmux.internal.platform.bc.BcCrypto;
import org.junit.jupiter.api.Test;

/** The android-paths profile really runs zmux on platform threads and BouncyCastle. */
class AndroidPathsTest {
    @Test void theProfileTakesTheAndroidPaths() throws Exception {
        assumeTrue(AndroidPaths.active(), "the android-paths profile is off");
        assertFalse(ZmuxThreads.virtual());
        assertInstanceOf(BcCrypto.class, ZmuxCrypto.get());
    }
}
