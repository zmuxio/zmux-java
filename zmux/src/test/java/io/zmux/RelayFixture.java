package io.zmux;

import io.zmux.carrier.PipeIo;
import io.zmux.internal.core.CoreConfig;
import io.zmux.internal.loop.Bootstrap;
import io.zmux.internal.wire.TransportParams;
import java.io.IOException;

/** Root-package setup and observations used by relay tests. */
public final class RelayFixture {
    private RelayFixture() {}
    public static boolean ackTime(ZmuxSession session) { return session.core.features().ackTime(); }
    public static ZmuxConfig config(EventLoops loops) { return SpliceTest.config(loops); }

    public static Object run(ZmuxStream stream, java.util.concurrent.Callable<Object> step) throws IOException {
        return stream.session.run(op -> {
            try { return step.call(); }
            catch (io.zmux.internal.core.CoreException failure) { throw failure; }
            catch (Exception failure) { throw new AssertionError(failure); }
        });
    }

    public static ZmuxSession start(EventLoops loops, PipeIo pipe, ZmuxConfig cfg, boolean reset, Long max) throws IOException {
        var core = cfg.toCore(CoreConfig.Role.RESPONDER, CoreConfig.Role.RESPONDER);
        if (!reset) core.local().present &= ~(TransportParams.ANY_ZMUX | TransportParams.RESET_AT);
        if (max != null) core.local().maxDatagramFrameSize = max + 4;
        return Zmux.started(Bootstrap.external(() -> loops.group().next(), core, pipe, cfg.driverHooks));
    }
}
