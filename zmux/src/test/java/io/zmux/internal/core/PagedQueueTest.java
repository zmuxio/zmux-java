package io.zmux.internal.core;

import static org.junit.jupiter.api.Assertions.*;
import java.util.ArrayDeque;
import org.junit.jupiter.api.Test;

class PagedQueueTest {
    @Test void aSingleSampleNeedsNoPageAndPromotionPreservesItsReplacement() {
        var q = new PagedQueue<Integer>();
        assertThrows(java.util.NoSuchElementException.class, q::getFirst);
        q.add(1);
        assertEquals(1, q.set(0, 2));
        assertEquals(2, q.getFirst());
        assertNull(Poke.get(q, "pages"));
        q.discard(1);
        assertTrue(q.isEmpty());
        assertNull(Poke.get(q, "first"));
        q.add(3);
        q.add(4);
        assertEquals(java.util.List.of(3, 4), q);
        assertNull(Poke.get(q, "first"));
        q.discard(1);
        assertEquals(4, q.getFirst());
        q.discard(1);
        assertTrue(q.isEmpty());
    }

    @Test void extremaPromoteOnlyWhenTwoObservationsSurvive() {
        for (boolean maximum : new boolean[] {false, true}) {
            var q = new Windowed(maximum);
            double best = maximum ? 3 : 1;
            q.update(0, 2, 5);
            q.update(1, best, 5);
            assertEquals(best, q.get());
            assertNull(Poke.get(q, "at"));
            q.update(6, 2, 5);
            assertEquals(best, q.get());
            q.prune(7, 5);
            assertEquals(2, q.get());
            q.prune(12, 5);
            assertFalse(q.has());
        }
    }

    @Test void streamProbesLeaveTheQueueUnallocatedUntilFirstWrite() throws Exception {
        var session = PipeTargetTest.session();
        session.streams.peerLimits(1, 0);
        var stream = session.streams.openStream(true);
        session.send.backing(stream);
        stream.stats();
        assertEquals(0, stream.unsent());
        assertNull(Poke.get(stream.snd, "q"));
        session.send.write(stream, java.nio.ByteBuffer.allocate(1), false);
        assertNotNull(Poke.get(stream.snd, "q"));
        session.finishClose();
    }

    @Test void packedHistoryReusesWrappedStorageAndReturnsExcessAfterBurst() {
        var segments = new LongTriples();
        var marks = new LongList();
        for (int i = 0; i < 8192; i++) {
            segments.add(i, i + 1, i + 2);
            marks.add(i);
        }
        var backing = segments.values;
        for (int i = 0; i < 20000; i++) {
            assertEquals(i, segments.a(0));
            assertEquals(i + 1, segments.b(0));
            assertEquals(i + 2, segments.c(0));
            assertEquals(i, marks.get(0));
            segments.removeFirst(1);
            marks.removeFirst(1);
            segments.add(i + 8192, i + 8193, i + 8194);
            marks.add(i + 8192);
        }
        assertSame(backing, segments.values);
        segments.removeFirst(8190);
        marks.removeFirst(8190);
        marks.shortenFrom(28191, 1);
        assertEquals(28190, marks.get(1));
        assertEquals(28193, segments.c(1));
        assertEquals(3 * PagedQueue.PAGE, segments.values.length);
        assertEquals(PagedQueue.PAGE, marks.values.length);
    }

    @Test void wrapGrowAndShrinkKeepSequence() {
        var queue = new PagedQueue<Integer>();
        var reference = new ArrayDeque<Integer>();
        for (int i = 0; i < 20; i++) {
            for (int k = 0; k < 4093; k++) {
                queue.add(k);
                reference.add(k);
            }
            int n = queue.size() - i;
            queue.discard(n);
            for (int k = 0; k < n; k++) reference.removeFirst();
            assertArrayEquals(reference.toArray(), queue.toArray());
        }
    }
}
