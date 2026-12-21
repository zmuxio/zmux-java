package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.HandshakeShaper;
import io.zmux.carrier.HandshakeShaper.UnitPlan;
import io.zmux.carrier.PipeIo;
import io.zmux.seal.*;
import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The handshake hook shared by Establish and Join, and split carriers. */
@Timeout(60)
class HandshakePlanTest {
    private static final Duration WAIT = Duration.ofSeconds(10);

    @Test void theHookPlansEveryMessageOfAnEstablishAndAJoin() throws Exception {
        Set<String> asked = ConcurrentHashMap.newKeySet();
        HandshakeShaper shaper = v -> {
            asked.add(v.handshake() + "/" + v.message());
            return new UnitPlan(700, 0, 0, Duration.ofMillis(1));
        };
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = SealTest.sessions(loops).shaping(ShapingConfig.builder().handshakeShaper(shaper).build()).build();
            var lc = ListenerConfig.builder().session(cfg).inboundTransform(
                    Seal.server(ServerConfig.builder(SealTest.gate(null)).staticKey(SealTest.NODE).shaper(shaper).build())).build();
            try (var l = Zmux.listener(lc).serve(NetworkTest.any())) {
                InetSocketAddress at = l.localAddress();
                PipeIo p = SealTest.establish(SealTest.tcp(at), SealTest.client().shaper(shaper).build());
                try (var c = Zmux.start(p, Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                    c.addPipe(Zmux.dial(at, DialOptions.DEFAULT), PipeOptions.defaults());
                    assertTrue(asked.containsAll(Set.of("establish/hello", "establish/reply", "establish/finish", "join/reply", "join/confirm")), asked.toString());
                    assertTrue(asked.contains("join/hello") || asked.contains("join/hello_early"), asked.toString());
                    SealTest.echo(c, s);
                }
            }
        }
    }

    @Test void aJoinWorksWithoutCallingHandshakeShapersWhileDisabled() throws Exception {
        Set<String> asked = ConcurrentHashMap.newKeySet();
        HandshakeShaper hook = view -> {
            asked.add(view.message());
            return new UnitPlan(700, 0, 0, Duration.ZERO);
        };
        try (EventLoops loops = EventLoops.create(1)) {
            ZmuxConfig cfg = SealTest.sessions(loops).shaping(ShapingConfig.builder().handshakeShaper(hook).build()).build();
            var listener = ListenerConfig.builder().session(cfg).inboundTransform(
                    Seal.server(ServerConfig.builder(SealTest.gate(null)).staticKey(SealTest.NODE).build())).build();
            try (var l = Zmux.listener(listener).serve(NetworkTest.any())) {
                PipeIo pipe = SealTest.establish(SealTest.tcp(l.localAddress()), SealTest.client().build());
                try (var client = Zmux.start(pipe, Role.CLIENT, cfg); var server = l.accept(WAIT)) {
                    assertEquals(io.zmux.shaping.ShapingBudget.LIGHTWEIGHT, client.shaping().budget());
                    client.shaping().disable();
                    server.shaping().disable();
                    assertNull(client.shaping().budget());
                    client.addPipe(Zmux.dial(l.localAddress(), DialOptions.DEFAULT), PipeOptions.defaults());
                    assertTrue(asked.isEmpty(), asked.toString());
                    SealTest.echo(client, server);
                }
            }
        }
    }

    @Test void aSplitCarrierRunsOneEstablishAcrossItsHalvesInEveryMode() throws Exception {
        for (RecordMode mode : List.of(RecordMode.SEALED, RecordMode.BOUND)) {
            try (EventLoops loops = EventLoops.create(2)) {
                ZmuxConfig cfg = SealTest.sessions(loops).security(SecurityConfig.builder().allowRecordMode((c, m, peer) -> true).build()).build();
                int[] calls = new int[1];
                var seal = Seal.server(ServerConfig.builder(SealTest.gate(null)).staticKey(SealTest.NODE).allowRecordMode((c, m, peer) -> c.isSecure()).build());
                InboundTransform once = (carrier, ctx) -> { calls[0]++; return seal.transform(carrier, ctx); };
                try (ZmuxListener l = Zmux.listener(ListenerConfig.builder().session(cfg).inboundTransform(once).build())) {
                    var up = MemoryPipe.pair(Framing.BYTE_STREAM);
                    var down = MemoryPipe.pair(Framing.BYTE_STREAM);
                    PipeIo.Exporter eu = (x, y, n) -> new byte[n], ed = (x, y, n) -> { byte[] b = new byte[n]; b[0] = 1; return b; };
                    String token = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[16]);
                    var src = new InetSocketAddress("127.0.0.1", 9);
                    l.adapter().handle(PipeIo.of(up[1].reader(), PipeIo.NO_WRITER).withCapabilities(caps -> caps.exporter(eu).carrierSecure(true)), JoinHint.pair(token, true, src));
                    l.adapter().handle(PipeIo.of(PipeIo.NO_READER, down[1].writer()).withCapabilities(caps -> caps.exporter(ed).carrierSecure(true)), JoinHint.pair(token, false, src));
                    PipeIo client = PipeIo.split(PipeIo.of(PipeIo.NO_READER, up[0].writer()).withCapabilities(caps -> caps.exporter(eu).carrierSecure(true)),
                            PipeIo.of(down[0].reader(), PipeIo.NO_WRITER).withCapabilities(caps -> caps.exporter(ed).carrierSecure(true)));
                    PipeIo p = Seal.establish(client, SealTest.client().mode(mode).build()).toCompletableFuture().get(10, TimeUnit.SECONDS);
                    try (var c = Zmux.start(p, Role.CLIENT, cfg); var s = l.accept(WAIT)) {
                        assertEquals(1, calls[0]);
                        assertEquals(mode, s.info().weakestRecordMode());
                        SealTest.echo(c, s);
                    }
                }
            }
        }
    }

    @Test void aSplitIsSecureOnlyWhenBothHalvesDeclareIt() {
        var a = MemoryPipe.pair(Framing.BYTE_STREAM);
        var b = MemoryPipe.pair(Framing.BYTE_STREAM);
        PipeIo.Exporter e = (x, y, n) -> new byte[n];
        PipeIo up = PipeIo.of(PipeIo.NO_READER, a[0].writer()).withCapabilities(caps -> caps.exporter(e));
        PipeIo down = PipeIo.of(b[0].reader(), PipeIo.NO_WRITER).withCapabilities(caps -> caps.exporter(e));
        assertFalse(PipeIo.split(up.withCapabilities(caps -> caps.carrierSecure(true)), down).isCarrierSecure());
        assertFalse(PipeIo.split(up, down.withCapabilities(caps -> caps.carrierSecure(true))).isCarrierSecure());
        assertTrue(PipeIo.split(up.withCapabilities(caps -> caps.carrierSecure(true)), down.withCapabilities(caps -> caps.carrierSecure(true))).isCarrierSecure());
    }
}
