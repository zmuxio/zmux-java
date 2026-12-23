package io.zmux;

import static org.junit.jupiter.api.Assertions.*;
import io.zmux.carrier.*;
import io.zmux.shaping.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class ShapedPipeTest {
    /** A factory that records the pipes it is asked for and shapes none of them. */
    static final class Seen implements ShaperFactory {
        final List<ShapedPipe> pipes = new CopyOnWriteArrayList<>();
        final BlockingQueue<ShapedPipe> installed = new LinkedBlockingQueue<>();
        int observed;
        @Override public Shaper create(ShapedPipe pipe) { pipes.add(pipe); installed.add(pipe); return null; }
        Set<CarrierKind> kinds() {
            Set<CarrierKind> s = new HashSet<>();
            for (ShapedPipe p : pipes) s.add(p.carrier());
            return s;
        }
        void await(int n) throws InterruptedException {
            for (; observed < n; observed++) installed.take();
        }
    }

    static ZmuxConfig.Builder multipath(ZmuxConfig.Builder b) {
        return b
                .multipath(b.multipath().toBuilder().steadyAttachments(4).pipeAuth(PipeAuth.builder().psk(new byte[32]).endToEnd(true).build()).build())
                .scheduling(Scheduling.builder().noProbation().build());
    }

    /** A server configured with a shaper pads its very first record and every one after. */
    @Test void aConfiguredServerIsShapedFromItsFirstRecord() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var ex = Executors.newVirtualThreadPerTaskExecutor()) {
            var shaped = ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .shaping(ShapingConfig.builder().shaper(ShapingTest.planShaper(p -> p.padMultiple(64))).build()).build();
            var plain = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            var m = MemoryPipe.pair(Framing.BYTE_STREAM);
            var rec = new ShapingTest.Recorder(m[1].writer());
            rec.startNow();
            PipeIo s = PipeIo.of(m[1].reader(), rec).withLabel("memory");
            Future<ZmuxSession> sf = ex.submit(() -> Zmux.start(s, Role.SERVER, shaped));
            try (var client = Zmux.start(m[0], Role.CLIENT, plain); var server = sf.get(5, TimeUnit.SECONDS)) {
                ShapingTest.transfer(server, client, 5000);
                var recs = rec.records();
                assertFalse(recs.isEmpty());
                for (int[] r : recs) assertEquals(0, (io.zmux.internal.wire.VarInt.length(r[0]) + r[0]) % 64, "record of " + r[0] + " frames bytes");
            }
        }
    }

    /** Both sides' factories see each pipe's declared kind, joined pipes included; events and stats carry it. */
    @Test void factoriesSeeTheDeclaredKindOfEveryPipe() throws Exception {
        try (EventLoops loops = EventLoops.create(2); var unused = Executors.newVirtualThreadPerTaskExecutor()) {
            Seen cs = new Seen(), ss = new Seen();
            var ccfg = multipath(ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build()))
                    .shaping(ShapingConfig.builder().shaper(cs).build()).build();
            var scfg = multipath(ZmuxConfig.builder()
                    .runtime(RuntimeConfig.builder().eventLoops(loops).build()))
                    .shaping(ShapingConfig.builder().shaper(ss).build()).build();
            try (var listener = Zmux.listener(ListenerConfig.of(scfg))) {
                var first = MemoryPipe.pair(Framing.MESSAGES);
                listener.adapter().handle(first[1].withCarrier(CarrierKind.WEBSOCKET), JoinHint.inBand(TestAddr.peer("peer")));
                try (var client = Zmux.start(first[0].withCarrier(CarrierKind.WEBSOCKET), Role.CLIENT, ccfg);
                     var server = listener.accept(Duration.ofSeconds(5))) {
                    ShapingTest.transfer(client, server, 100);
                    ShapingTest.transfer(server, client, 100);
                    var second = MemoryPipe.pair(Framing.BYTE_STREAM);
                    listener.adapter().handle(second[1].withCarrier(CarrierKind.STREAMING), JoinHint.inBand(TestAddr.peer("peer")));
                    ZmuxPipe joined = client.addPipe(second[0].withCarrier(CarrierKind.STREAMING), PipeOptions.defaults());
                    assertEquals(CarrierKind.STREAMING, joined.stats().orElseThrow().carrier());
                    cs.await(2); ss.await(2);
                    assertEquals(Set.of(CarrierKind.WEBSOCKET, CarrierKind.STREAMING), cs.kinds());
                    assertEquals(Set.of(CarrierKind.WEBSOCKET, CarrierKind.STREAMING), ss.kinds());
                    for (ShapedPipe p : cs.pipes) {
                        assertEquals(p.id().value() == 0 ? CarrierKind.WEBSOCKET : CarrierKind.STREAMING, p.carrier(), p.toString());
                    }
                    Set<CarrierKind> evented = new HashSet<>();
                    while (!evented.contains(CarrierKind.STREAMING)) {
                        if (client.nextEvent(Duration.ofSeconds(5)) instanceof SessionEvent.PipeAdded c) evented.add(c.carrier());
                    }
                    assertTrue(evented.contains(CarrierKind.STREAMING), evented.toString());
                }
            }
        }
    }

    /** A raw TCP carrier is of kind raw, on either end. */
    @Test void aRawTcpCarrierIsOfKindRaw() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            Seen cs = new Seen(), ss = new Seen();
            var ccfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).shaping(ShapingConfig.builder().shaper(cs).build()).build();
            var scfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).shaping(ShapingConfig.builder().shaper(ss).build()).build();
            try (var listener = Zmux.listener(ListenerConfig.of(scfg)).serve(NetworkTest.any());
                 var client = Zmux.start(Zmux.dial(listener.localAddress(), DialOptions.DEFAULT), Role.CLIENT, ccfg);
                 var server = listener.accept(Duration.ofSeconds(5))) {
                ShapingTest.transfer(client, server, 100);
                cs.await(1); ss.await(1);
                assertEquals(Collections.singleton(CarrierKind.RAW), cs.kinds());
                assertEquals(Collections.singleton(CarrierKind.RAW), ss.kinds());
                assertEquals(CarrierKind.RAW, client.pipes().getFirst().stats().orElseThrow().carrier());
            }
        }
    }
}
