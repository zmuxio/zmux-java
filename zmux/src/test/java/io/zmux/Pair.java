package io.zmux;

import java.io.IOException;
import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeIo;
import java.util.concurrent.CompletableFuture;

/**
 * Two connected sessions for tests. A server whose configuration offers multipath is accepted
 * through a listener, since a server session without one cannot accept joins.
 */
public record Pair(ZmuxSession client, ZmuxSession server, ZmuxListener listener) implements AutoCloseable {
    public Pair(ZmuxSession client, ZmuxSession server) { this(client, server, null); }

    public static Pair memory(ZmuxConfig cfg) throws Exception {
        return memory(cfg, cfg, Framing.BYTE_STREAM);
    }

    public static Pair memory(ZmuxConfig ccfg, ZmuxConfig scfg, Framing framing) throws Exception {
        return open(MemoryPipe.pair(framing), ccfg, scfg);
    }

    public static Pair open(PipeIo[] p, ZmuxConfig ccfg, ZmuxConfig scfg) throws Exception {
        if (scfg.isMultipath()) {
            ZmuxListener l = Zmux.listener(ListenerConfig.of(scfg));
            l.adapter().handle(p[1], JoinHint.inBand(TestAddr.peer("pair")));
            ZmuxSession c = Zmux.start(p[0], Role.CLIENT, ccfg);
            return new Pair(c, l.accept(java.time.Duration.ofSeconds(5)), l);
        }
        CompletableFuture<ZmuxSession> server = CompletableFuture.supplyAsync(() -> {
            try {
                return Zmux.start(p[1], Role.SERVER, scfg);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }, r -> Thread.ofVirtual().start(r));
        ZmuxSession c = Zmux.start(p[0], Role.CLIENT, ccfg);
        return new Pair(c, server.get());
    }

    @Override
    public void close() throws IOException {
        client.close();
        server.close();
        SessionTestSupport.discardInput(client);
        SessionTestSupport.discardInput(server);
        client.awaitClosed();
        server.awaitClosed();
        if (listener != null) listener.close();
    }
}
