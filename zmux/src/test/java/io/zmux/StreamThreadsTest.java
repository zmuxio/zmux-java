package io.zmux;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

import io.zmux.helper.PacketStream;
import io.zmux.internal.platform.ZmuxThreads;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * With platform threads (Android's, and the android-paths test profile's) zmux's threads follow its pipes and
 * listeners: a stream starts none, a packet stream either.
 */
@Timeout(60)
class StreamThreadsTest {
    @Test void streamsStartNoThreads() throws Exception {
        assumeFalse(ZmuxThreads.virtual(), "virtual threads are chosen; the android-paths profile runs this");
        try (var loops = EventLoops.create(1); var pair = Pair.memory(NonBlockingCallsTest.small(loops))) {
            exchange(pair, 1);
            Set<Thread> before = Thread.getAllStackTraces().keySet();
            exchange(pair, 200);
            assertEquals(List.of(), startedSince(before), "threads started while streams opened and closed");
        }
    }

    @Test void receivingPacketsStartsNoThreads() throws Exception {
        assumeFalse(ZmuxThreads.virtual(), "virtual threads are chosen; the android-paths profile runs this");
        try (var loops = EventLoops.create(1); var pair = Pair.memory(NonBlockingCallsTest.small(loops))) {
            exchange(pair, 1);
            Set<Thread> before = Thread.getAllStackTraces().keySet();
            var receivers = new ArrayList<PacketStream>();
            var waiting = new ArrayList<ZmuxFuture<StreamDatagram>>();
            for (int i = 0; i < 20; i++) {
                var receiver = PacketStream.open(pair.client());
                receivers.add(receiver);
                assertThrows(java.net.SocketTimeoutException.class, () -> receiver.receivePacket(Duration.ZERO));
                waiting.add(receiver.receivePacketAsync());
            }
            assertEquals(List.of(), startedSince(before), "threads started while packet streams receive");
            for (var future : waiting) assertFalse(future.isDone());
            for (var receiver : receivers) receiver.abort(0);
        }
    }

    /** The zmux threads running now that did not run before, the shared pool's aside. */
    private static List<String> startedSince(Set<Thread> before) {
        List<String> started = new ArrayList<>();
        for (Thread t : Thread.getAllStackTraces().keySet()) {
            if (!before.contains(t) && t.getName().startsWith("zmux-") && !t.getName().startsWith("zmux-pool-")) started.add(t.getName());
        }
        return started;
    }

    private static void exchange(Pair pair, int streams) throws Exception {
        for (int i = 0; i < streams; i++) {
            try (var out = pair.client().openBi(Preamble.EMPTY)) {
                out.write(new byte[] {(byte) i});
                out.finish();
                try (var in = pair.server().acceptBi(Duration.ofSeconds(5))) {
                    assertArrayEquals(new byte[] {(byte) i}, in.readToEnd(16));
                }
            }
        }
    }
}
