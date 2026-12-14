package io.zmux.internal.loop;

import io.zmux.internal.core.CoreException;
import io.zmux.internal.core.Stream;
import io.zmux.internal.core.StreamError;
import java.util.function.Consumer;

/**
 * The loop side of a session's stream lanes: which lanes exist
 * and the stream commands that must order with lane data. On the session's loop only.
 */
public final class LaneTable {
    private final SessionRuntime driver;

    LaneTable(SessionRuntime driver) {
        this.driver = driver;
    }


    /** A stream's two lanes; either is null when the stream lacks that part. */
    public record StreamLanes(Stream stream, SendLane send, RecvLane recv) {}

    private final java.util.IdentityHashMap<Stream, StreamLanes> map = new java.util.IdentityHashMap<>(1);

    /** The lanes of st, created on first use; on the loop. */
    public StreamLanes of(Stream st) {
        StreamLanes l = map.get(st);
        if (l != null) return l;
        l = new StreamLanes(st, st.hasSend() ? new SendLane(driver, st) : null, st.hasRecv() ? new RecvLane(driver, st) : null);
        map.put(st, l);
        if (driver.finished()) {
            if (l.send() != null) l.send().sessionEnded(CoreException.session(driver.terminal()));
            if (l.recv() != null) l.recv().sessionEnded(CoreException.session(driver.terminal()));
        } else {
            if (l.recv() != null) l.recv().pump();
            if (l.send() != null) l.send().drain();
        }
        return l;
    }

    /** Ends st's lanes for a local stop of its receiving part; on the loop. */
    public void stopReceiving(Stream st, long code) {
        StreamLanes l = map.get(st);
        if (l != null && l.recv() != null) l.recv().close();
        driver.core.receiving().stop(st, code);
        if (l != null && l.recv() != null) {
            l.recv().appDone = true;
            driver.post(() -> partEnded(st));
        }
    }

    /** Moves written data into the core before a command that must follow it; on the loop. */
    public void flushSending(Stream st) {
        StreamLanes l = map.get(st);
        if (l != null && l.send() != null) l.send().drain();
    }

    /** Resets st's sending part after the data written before; on the loop. */
    public void resetSending(Stream st, long code) {
        flushSending(st);
        driver.core.sending().reset(st, code);
        endSending(st);
        StreamLanes l = map.get(st);
        if (l != null && l.send() != null) {
            l.send().appDone = true;
            driver.post(() -> partEnded(st));
        }
    }

    /**
     * One part of st ended for the application. Once it is done with both, as after reading the end and
     * finishing, the stream is released as if its handle were closed: a graceful shutdown does not wait
     * for handles nobody will close; on the loop.
     */
    void partEnded(Stream st) {
        StreamLanes l = map.get(st);
        if (l == null) return;
        if ((l.send() == null || l.send().appDone) && (l.recv() == null || l.recv().appDone)) endStream(st);
    }

    /** Releases st as ended: as {@link #releaseStream}, keeping the datagrams queued for it readable; on the loop. */
    private void endStream(Stream st) {
        StreamLanes l = map.remove(st);
        if (l != null && l.recv() != null) l.recv().close();
        driver.pickers.forget(st);
        driver.core.streams().releaseEnded(st);
        endSending(st, l);
    }

    private void endSending(Stream st) {
        endSending(st, map.get(st));
    }

    private void endSending(Stream st, StreamLanes l) {
        if (l == null || l.send() == null) return;
        CoreException e = driver.core.sending().writeError(st);
        // A part that finished cleanly ended well: its release is no failure for the lane's watcher.
        l.send().terminate(e != null ? e : CoreException.stream(StreamError.of(
                StreamError.Kind.CLOSED_LOCALLY, -1)), !l.send().appDone);
        l.send().drain();
    }

    /** Releases st (handle closed or collected): both lanes end, then the core releases it; on the loop. */
    public void releaseStream(Stream st) {
        StreamLanes l = map.remove(st);
        if (l != null && l.recv() != null) l.recv().close();
        driver.pickers.forget(st);
        driver.core.streams().release(st);
        endSending(st, l);
    }

    /** Declines st before reading; on the loop. */
    public void rejectStream(Stream st) {
        StreamLanes l = map.get(st);
        if (l != null && l.recv() != null) l.recv().close();
        flushSending(st);
        driver.core.streams().reject(st);
        endSending(st);
    }

    /** Hands st's sending to loop-run code: written data moves into the core, no lease is granted again; on the loop. */
    public void hostOwnSend(Stream st) {
        StreamLanes l = of(st);
        if (l.send() != null) l.send().hostTakeover();
    }

    /** Watches the receiving lane's failure or final-offset changes, on its loop. Null removes the watcher. */
    public void watchRecvEnd(Stream st, Consumer<CoreException> watcher) {
        StreamLanes l = watcher == null ? map.get(st) : of(st);
        if (l != null && l.recv() != null) l.recv().watchEnd(watcher);
    }

    /** Calls watcher (on the loop) with the outcome that ends st's sending lane; null removes it. */
    public void watchSendEnd(Stream st, Consumer<CoreException> watcher) {
        StreamLanes l = watcher == null ? map.get(st) : of(st);
        if (l != null && l.send() != null) l.send().watchEnd(watcher);
    }

    /** Makes loop-run code st's only reader: reader (null: none) runs after each push; on the loop. */
    public RecvLane hostOwnRecv(Stream st, Runnable reader) {
        StreamLanes l = of(st);
        if (l.recv() != null) l.recv().hostReader(reader);
        return l.recv();
    }

    /** The session ended: every lane ends with outcome; on the loop. */
    void sessionEnded(CoreException outcome) {
        for (StreamLanes l : map.values()) {
            if (l.send() != null) l.send().sessionEnded(outcome);
            if (l.recv() != null) l.recv().sessionEnded(outcome);
        }
    }
}
