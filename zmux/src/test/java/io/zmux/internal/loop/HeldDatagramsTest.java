package io.zmux.internal.loop;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.CarrierChannel;
import io.zmux.internal.memory.MemoryBudget;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Datagrams of a carrier that is no session yet. */
class HeldDatagramsTest {
    private static final class Channel implements CarrierChannel {
        Sink sink;
        int stopped;
        @Override public long channelStreamId() { return -1; }
        @Override public int maxChannelDatagram() { return 100; }
        @Override public void send(byte[] datagram, Expiry expiry, java.util.function.Consumer<Outcome> completed) {}
        @Override public Runnable receive(Sink to) { sink = to; return () -> stopped++; }
        void arrive(int... b) {
            var bytes = ByteBuffer.allocate(b.length);
            for (int v : b) bytes.put((byte) v);
            sink.datagram(bytes, 0, b.length);
        }
    }

    @Test void whatWasKeptPrecedesWhatFollows() {
        var channel = new Channel();
        var budget = new MemoryBudget(1000, null);
        var held = new HeldDatagrams(channel, budget, 2, 5);
        channel.arrive(1, 1);
        channel.arrive(2, 2, 2, 2); // beyond the bytes
        channel.arrive(3);
        channel.arrive(4); // beyond the entries
        assertEquals(3, budget.used());
        List<Integer> got = new ArrayList<>();
        held.open((b, pos, end) -> {
            got.add((int) b.get(pos));
            if (got.size() == 1) channel.arrive(5); // while the kept ones are handed over
        });
        channel.arrive(6);
        assertEquals(List.of(1, 3, 5, 6), got);
        assertEquals(0, budget.used());
        held.close();
        held.close();
        assertEquals(1, channel.stopped);
    }

    @Test void theEndOfTheCarrierReleasesWhatWasKept() {
        var channel = new Channel();
        var budget = new MemoryBudget(1000, null);
        var held = new HeldDatagrams(channel, budget, 2, 50);
        channel.arrive(1, 1);
        held.close();
        channel.arrive(2);
        assertEquals(0, budget.used());
        held.open((b, pos, end) -> fail("closed"));
    }
}
