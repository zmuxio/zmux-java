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
        return install(create(st));
    }

    private StreamLanes create(Stream st) {
        return new StreamLanes(st, st.hasSend() ? new SendLane(driver, st) : null, st.hasRecv() ? new RecvLane(driver, st) : null);
    }

    /** Publish lane installation ahead of any commands the returned handle can submit. */
    public StreamLanes tryOpen(Stream prepared) throws CoreException {
        try {
            driver.core.streams().tryOpen(prepared);
        } catch (CoreException error) {
            if (error.reason() == CoreException.Reason.STREAM_LIMIT)
                driver.mailbox().offer(() -> driver.core.streams().markStreamsBlocked(prepared.hasRecv() ? 0 : 1));
            throw error;
        }
        var lanes = create(prepared);
        if (!driver.mailbox().offer(new Mailbox.Command() {
            @Override public void run() {
                if (driver.core.error() != null) {
                    abandon(driver.core.error().cause());
                    return;
                }
                driver.core.streams().registerOpen(prepared);
                install(lanes);
            }
            @Override public void abandon(Throwable terminal) {
                driver.core.streams().abandonOpen(prepared);
                var failure = CoreException.session(driver.terminal());
                lanes.send().sessionEnded(failure);
                if (lanes.recv() != null) lanes.recv().sessionEnded(failure);
            }
        })) {
            driver.core.streams().abandonOpen(prepared);
            throw CoreException.session(driver.terminal());
        }
        return lanes;
    }

    private StreamLanes install(StreamLanes l) {
        map.put(l.stream(), l);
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
    }

    /** Moves written data into the core before a command that must follow it; on the loop. */
    public void flushSending(Stream st) {
        StreamLanes l = map.get(st);
        if (l != null && l.send() != null) l.send().drain();
    }

    /** Resets st's sending part after the data written before; on the loop. */
    public void resetSending(Stream st, long code) {
        flushSending(st);
        StreamLanes l = map.get(st);
        driver.core.sending().reset(st, code);
        endSending(st, l);
    }

    /** Detach loop indexes only. A retained handle still owns its lanes and their original outcomes. */
    void discarded(Stream st) {
        map.remove(st);
        driver.pickers.forget(st);
    }

    private void endSending(Stream st, StreamLanes l) {
        if (l == null || l.send() == null) return;
        CoreException e = driver.core.sending().writeError(st);
        // A part that finished cleanly ended well: its release is no failure for the lane's watcher.
        l.send().terminate(e != null ? e : CoreException.stream(StreamError.of(
                StreamError.Kind.CLOSED_LOCALLY, -1)), !l.send().finished());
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
        endSending(st, l);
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
