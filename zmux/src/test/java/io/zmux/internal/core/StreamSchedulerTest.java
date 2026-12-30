package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class StreamSchedulerTest {
    @Test void aTurnEndsAlsoWhenAStreamAheadWasPassedOver() throws Exception {
        Session s = CounterSemanticsTest.established();
        var sched = new StreamScheduler();
        Stream[] st = new Stream[3];
        for (int i = 0; i < st.length; i++) {
            st[i] = s.streams.openStream(true);
            s.send.write(st[i], ByteBuffer.allocate(100), false);
            s.sched.remove(st[i]);
            sched.ensure(st[i]);
        }
        sched.served(st[1], StreamScheduler.QUANTUM / 2);
        assertEquals(List.of(st[0], st[1], st[2]), order(sched));
        sched.served(st[1], StreamScheduler.QUANTUM / 2);
        assertEquals(List.of(st[0], st[2], st[1]), order(sched));
        sched.served(st[0], StreamScheduler.QUANTUM);
        assertEquals(List.of(st[2], st[1], st[0]), order(sched));
    }

    private static List<Stream> order(StreamScheduler sched) {
        var out = new ArrayList<Stream>();
        var it = new StreamScheduler.Iter().reset(sched);
        for (Stream st = it.next(); st != null; st = it.next()) out.add(st);
        return out;
    }
}
