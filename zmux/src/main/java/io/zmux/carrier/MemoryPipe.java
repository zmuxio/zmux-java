package io.zmux.carrier;

import io.zmux.internal.util.Futures;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;

/** In-memory pipe inputs connected back to back, for tests and in-process sessions. */
public final class MemoryPipe {
    private MemoryPipe() {}

    /** Two connected pipe inputs: what one writes, the other reads. */
    public static PipeIo[] pair(Framing framing) {
        End a = new End(), b = new End();
        return new PipeIo[] {
            PipeIo.of(a, new Out(b, framing)).withFraming(framing).withLabel("memory"),
            PipeIo.of(b, new Out(a, framing)).withFraming(framing).withLabel("memory")
        };
    }

    /** The receiving end: buffers what arrives before start. Callbacks run without the lock: they may close either half. */
    private static final class End implements PipeReader, io.zmux.internal.spi.AdapterPorts.ReleasingHalf {
        private final java.util.concurrent.CompletableFuture<Void> released = new java.util.concurrent.CompletableFuture<>();
        @Override public java.util.concurrent.CompletionStage<Void> released() { return Futures.minimal(released); }
        private boolean drained;
        private final ArrayDeque<Object> items = new ArrayDeque<>();
        private PipeReader.Sink sink;
        private boolean delivering;
        private boolean closed;

        @Override
        public void start(Sink s) {
            synchronized (this) { sink = s; }
            deliver();
        }

        @Override
        public void close() {
            Object[] left;
            synchronized (this) {
                if (closed) return;
                closed = true;
                left = items.toArray();
                items.clear();
            }
            for (Object item : left) drop(item);
            synchronized (this) {
                drained = true;
                if (delivering) return;
            }
            released.complete(null);
        }

        void push(Object item) {
            boolean gone;
            synchronized (this) {
                gone = closed;
                if (!gone) items.add(item);
            }
            if (gone) drop(item);
            else deliver();
        }

        private static void drop(Object item) {
            if (item instanceof Data d) d.release().run();
        }

        /** One thread delivers at a time, in order. What arrives meanwhile is left to it. */
        private void deliver() {
            while (true) {
                Object item;
                synchronized (this) {
                    if (delivering || sink == null || items.isEmpty()) return;
                    delivering = true;
                    item = items.poll();
                }
                try {
                    deliver(item);
                } finally {
                    boolean done;
                    synchronized (this) { delivering = false; done = drained; }
                    if (done) released.complete(null);
                }
            }
        }

        private void deliver(Object item) {
            if (item instanceof Data(ByteBuffer bytes, Runnable release)) {
                sink.onChunk(io.zmux.Chunk.of(bytes), release); // bytes is a fresh copy: no second one
                return;
            }
            close(); // nothing follows the end
            if (item instanceof Throwable t) sink.onError(t);
            else sink.onEnd();
        }
    }

    private static final Object EOF = new Object();

    /** A copied write; release completes the writer once the reader consumed every part. */
    private record Data(ByteBuffer bytes, Runnable release) {}

    private static Runnable once(Runnable r) {
        var done = new java.util.concurrent.atomic.AtomicBoolean();
        return () -> { if (done.compareAndSet(false, true)) r.run(); };
    }

    /** The sending end: copies each write to the peer, one copy per message (or per write of a byte stream). */
    private static final class Out implements PipeWriter, io.zmux.internal.spi.AdapterPorts.ReleasingHalf {
        private final java.util.concurrent.CompletableFuture<Void> released = new java.util.concurrent.CompletableFuture<>();
        @Override public java.util.concurrent.CompletionStage<Void> released() { return Futures.minimal(released); }
        private final End peer;
        private final Framing framing;
        private boolean done;

        Out(End peer, Framing framing) {
            this.peer = peer;
            this.framing = framing;
        }

        @Override
        public void write(OutboundBatch batch, Completion c) {
            ByteBuffer[] items;
            if (framing == Framing.MESSAGES) {
                items = new ByteBuffer[batch.messageCount()];
                for (int m = 0, from = 0; m < items.length; m++) {
                    int to = batch.messageEnd(m);
                    items[m] = gather(batch, from, to);
                    from = to;
                }
            } else {
                items = batch.bytes() == 0 ? new ByteBuffer[0] : new ByteBuffer[] {gather(batch, 0, batch.segmentCount())};
            }
            // The write completes when the reader released every part: the writer's backpressure.
            // An abort before that fails it, as a reset connection fails what it had not delivered.
            var left = new java.util.concurrent.atomic.AtomicInteger(items.length);
            var outcome = new java.util.concurrent.atomic.AtomicBoolean();
            Runnable fail = () -> { if (outcome.compareAndSet(false, true)) c.failed(new java.io.IOException("aborted")); };
            Runnable release = () -> {
                if (left.decrementAndGet() == 0 && outcome.compareAndSet(false, true)) {
                    synchronized (this) { pending.remove(fail); }
                    c.completed();
                }
            };
            boolean refused;
            synchronized (this) {
                refused = done;
                if (!refused && items.length > 0) pending.add(fail);
            }
            if (refused) { c.failed(new java.io.IOException("pipe closed")); return; }
            if (items.length == 0) { c.completed(); return; }
            for (ByteBuffer d : items) peer.push(new Data(d, once(release)));
        }

        /** The failures of the writes the reader has not consumed yet. */
        private final java.util.Set<Runnable> pending = new java.util.LinkedHashSet<>();

        private static ByteBuffer gather(OutboundBatch batch, int from, int to) {
            int n = 0;
            for (int i = from; i < to; i++) n += batch.segment(i).remaining();
            ByteBuffer copy = ByteBuffer.allocate(n);
            for (int i = from; i < to; i++) copy.put(batch.segment(i));
            return copy.flip();
        }

        @Override
        public void close() {
            synchronized (this) {
                if (done) return;
                done = true;
            }
            try { peer.push(EOF); } finally { released.complete(null); }
        }

        @Override
        public void abort(Throwable cause) {
            Runnable[] failing;
            synchronized (this) {
                if (done) return;
                done = true;
                failing = pending.toArray(new Runnable[0]);
                pending.clear();
            }
            try { peer.push(cause == null ? new java.io.IOException("aborted") : cause); }
            finally {
                for (Runnable f : failing) f.run();
                released.complete(null);
            }
        }
    }
}
