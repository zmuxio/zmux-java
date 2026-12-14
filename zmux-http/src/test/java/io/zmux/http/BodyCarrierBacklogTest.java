package io.zmux.http;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.DefaultChannelId;
import io.netty.channel.embedded.EmbeddedChannel;
import io.zmux.carrier.Framing;
import io.zmux.carrier.OutboundBatch;
import io.zmux.carrier.PipeWriter;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The body carrier reports the bytes it handed to its channel
 * and the channel has not yet written, per stream, never the connection's.
 */
@Timeout(30)
class BodyCarrierBacklogTest {
    /** Holds every write of the channel until the test completes it, as a socket that takes nothing yet. */
    private static final class Hold extends ChannelOutboundHandlerAdapter {
        final List<ChannelPromise> held = new ArrayList<>();

        @Override public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
            io.netty.util.ReferenceCountUtil.release(msg);
            held.add(promise);
        }
    }

    private static BodyCarrier carrier(EmbeddedChannel ch, Framing framing) {
        return new BodyCarrier(ch, framing, true, true, new BodyCarrier.Out() {
            @Override public Object content(ByteBuf data) { return data; }
            @Override public Object end() { return null; }
        }, () -> {}, e -> null);
    }

    private static PipeWriter.Completion counting(AtomicInteger completed) {
        return new PipeWriter.Completion() {
            @Override public void completed() { completed.incrementAndGet(); }
            @Override public void failed(Throwable cause) { completed.incrementAndGet(); }
        };
    }

    private static ByteBuffer bytes(int n) { return ByteBuffer.wrap(new byte[n]); }

    @Test void theCountFollowsTheBytesHandedToTheChannelUntilTheirWriteCompletes() {
        var hold = new Hold();
        var ch = new EmbeddedChannel(hold);
        try {
            var writer = carrier(ch, Framing.BYTE_STREAM).writer();
            assertEquals(0, writer.unsent().orElseThrow(), "a count from the first query declares the capability");
            var completed = new AtomicInteger();
            writer.write(OutboundBatch.of(bytes(5000)), counting(completed));
            ch.runPendingTasks();
            assertEquals(5000, writer.unsent().orElseThrow());
            assertEquals(0, completed.get());
            hold.held.getFirst().setSuccess();
            assertEquals(0, writer.unsent().orElseThrow());
            assertEquals(1, completed.get());
        } finally { ch.finishAndReleaseAll(); }
    }

    @Test void aFailedWriteLeavesNothingCounted() {
        var hold = new Hold();
        var ch = new EmbeddedChannel(hold);
        try {
            var writer = carrier(ch, Framing.BYTE_STREAM).writer();
            var completed = new AtomicInteger();
            writer.write(OutboundBatch.of(bytes(700)), counting(completed));
            ch.runPendingTasks();
            assertEquals(700, writer.unsent().orElseThrow());
            hold.held.getFirst().setFailure(new java.io.IOException("reset"));
            assertEquals(0, writer.unsent().orElseThrow());
            assertEquals(1, completed.get());
        } finally { ch.finishAndReleaseAll(); }
    }

    @Test void aBatchOfMessagesDrainsMessageByMessage() {
        var hold = new Hold();
        var ch = new EmbeddedChannel(hold);
        try {
            var writer = carrier(ch, Framing.MESSAGES).writer();
            writer.write(OutboundBatch.of(bytes(2), bytes(3), bytes(4)), counting(new AtomicInteger()));
            ch.runPendingTasks();
            assertEquals(3, hold.held.size());
            assertEquals(9, writer.unsent().orElseThrow());
            hold.held.getFirst().setSuccess();
            assertEquals(7, writer.unsent().orElseThrow());
            hold.held.get(1).setFailure(new java.io.IOException("reset"));
            assertEquals(4, writer.unsent().orElseThrow());
            hold.held.get(2).setSuccess();
            assertEquals(0, writer.unsent().orElseThrow());
        } finally { ch.finishAndReleaseAll(); }
    }

    @Test void aStreamOnASharedConnectionNeverReportsTheConnectionsBacklog() {
        // The connection holds the bytes of its other streams, written and not flushed.
        var parent = new EmbeddedChannel();
        var hold = new Hold();
        var stream = new EmbeddedChannel(parent, DefaultChannelId.newInstance(), true, false, hold);
        try {
            parent.write(Unpooled.wrappedBuffer(new byte[4000]));
            assertTrue(parent.unsafe().outboundBuffer().totalPendingWriteBytes() >= 4000);
            var writer = carrier(stream, Framing.BYTE_STREAM).writer();
            assertEquals(0, writer.unsent().orElseThrow(), "the connection's bytes are not the stream's");
            writer.write(OutboundBatch.of(bytes(300)), counting(new AtomicInteger()));
            stream.runPendingTasks();
            assertEquals(300, writer.unsent().orElseThrow(), "only the stream's own bytes");
        } finally {
            stream.finishAndReleaseAll();
            parent.finishAndReleaseAll();
        }
    }
}
