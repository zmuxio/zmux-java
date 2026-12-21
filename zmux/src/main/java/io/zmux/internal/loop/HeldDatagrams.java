package io.zmux.internal.loop;

import io.zmux.carrier.CarrierChannel;
import io.zmux.internal.memory.SharedMemory;
import io.zmux.internal.util.Bufs;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.List;

/**
 * The receiver of a carrier's datagram channel from before parameters that advertise it go out until a session takes
 * the channel: it keeps at most the receive queue those parameters configure, charged to the listener's memory, and
 * drops what exceeds it. Any thread.
 */
final class HeldDatagrams implements CarrierChannel.Sink {
    private final ArrayDeque<byte[]> queue = new ArrayDeque<>();
    private final SharedMemory memory;
    private final int entries;
    private final long room;
    private final Runnable stop;
    private long bytes;
    private boolean closed;
    /** Set once everything kept was delivered, so that it precedes what comes later. */
    private volatile CarrierChannel.Sink receiver;

    HeldDatagrams(CarrierChannel channel, SharedMemory memory, int entries, long room) {
        this.memory = memory;
        this.entries = entries;
        this.room = room;
        stop = channel.receive(this);
    }

    @Override public void datagram(ByteBuffer b, int pos, int end) {
        if (receiver == null && kept(b, pos, end)) return;
        var to = receiver;
        if (to != null) to.datagram(b, pos, end);
    }

    /** False when a receiver took over; a datagram without room is dropped. */
    private synchronized boolean kept(ByteBuffer b, int pos, int end) {
        if (receiver != null) return false;
        int n = end - pos;
        if (closed || queue.size() >= entries || n > room - bytes || (memory != null && !memory.tryCharge(n))) return true;
        bytes += n;
        byte[] copy = new byte[n];
        Bufs.get(b, pos, copy);
        queue.add(copy);
        return true;
    }

    /** Hands everything kept and everything later to the receiver; on its loop. */
    void open(CarrierChannel.Sink to) {
        while (true) {
            List<byte[]> due;
            synchronized (this) {
                if (closed) return;
                if (queue.isEmpty()) {
                    receiver = to;
                    return;
                }
                due = List.copyOf(queue);
                release();
            }
            for (byte[] datagram : due) to.datagram(ByteBuffer.wrap(datagram), 0, datagram.length);
        }
    }

    /** Ends the reception. */
    void close() {
        synchronized (this) {
            if (closed) return;
            closed = true;
            release();
        }
        stop.run();
    }

    private void release() {
        if (memory != null) memory.release(bytes);
        bytes = 0;
        queue.clear();
    }
}
