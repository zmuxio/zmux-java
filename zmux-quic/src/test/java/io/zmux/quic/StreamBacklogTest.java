package io.zmux.quic;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.netty.channel.ChannelPromise;
import io.netty.channel.DefaultChannelPromise;
import io.netty.channel.EventLoop;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.handler.codec.quic.QuicStreamChannel;
import io.netty.handler.codec.quic.QuicStreamChannelConfig;
import io.netty.handler.codec.quic.QuicStreamType;
import io.zmux.carrier.OutboundBatch;
import io.zmux.internal.core.CarrierInfo;
import io.zmux.internal.core.Framing;
import io.zmux.internal.loop.TransportInfo;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * A QUIC stream reports the bytes handed to it that its
 * channel has not completed, on the pipe's halves and on the transport a session takes the stream as, and nothing
 * of the connection its other streams share.
 */
@Timeout(60)
class StreamBacklogTest {
    /** A stream whose writes stay pending until the test completes their promises. */
    private static QuicStreamChannel stream(EventLoop loop, List<ChannelPromise> held) {
        QuicStreamChannel[] self = new QuicStreamChannel[1];
        QuicStreamChannelConfig config = (QuicStreamChannelConfig) Proxy.newProxyInstance(
                QuicStreamChannelConfig.class.getClassLoader(), new Class<?>[] {QuicStreamChannelConfig.class},
                (p, m, a) -> m.getReturnType().isInstance(p) ? p : primitive(m.getReturnType()));
        DefaultChannelPromise[] closed = new DefaultChannelPromise[1];
        self[0] = (QuicStreamChannel) Proxy.newProxyInstance(QuicStreamChannel.class.getClassLoader(),
                new Class<?>[] {QuicStreamChannel.class}, (p, m, a) -> switch (m.getName()) {
            case "config" -> config;
            case "type" -> QuicStreamType.BIDIRECTIONAL;
            case "eventLoop" -> loop;
            case "closeFuture" -> closed[0];
            case "isActive" -> true;
            case "writeAndFlush" -> {
                io.netty.util.ReferenceCountUtil.release(a[0]);
                ChannelPromise promise = new DefaultChannelPromise(self[0], loop);
                held.add(promise);
                yield promise;
            }
            case "hashCode" -> System.identityHashCode(p);
            case "equals" -> p == a[0];
            case "toString" -> "test stream";
            default -> m.getReturnType().isInstance(p) ? p : primitive(m.getReturnType());
        });
        closed[0] = new DefaultChannelPromise(self[0], loop);
        return self[0];
    }

    private static Object primitive(Class<?> t) {
        if (t == boolean.class) return false;
        if (t == int.class || t == long.class || t == short.class || t == byte.class) return 0;
        return null;
    }

    @Test void theCountFollowsTheBytesHandedToTheStreamOnEveryFace() throws Exception {
        var group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        try {
            EventLoop loop = group.next();
            List<ChannelPromise> held = new CopyOnWriteArrayList<>();
            var carrier = loop.submit(() -> new StreamCarrier(stream(loop, held), new NettyHost(loop), false, true))
                    .get(5, TimeUnit.SECONDS);
            var writer = carrier.halves().writer();
            var info = new TransportInfo(new CarrierInfo(Framing.BYTES, false, false, false, false), "", null, 0, 0);
            var transport = loop.submit(() -> new QuicTransport(new NettyHost(loop), carrier, info, null)).get(5, TimeUnit.SECONDS);
            assertEquals(0, writer.unsent().orElseThrow(), "a count from the first query declares the capability");
            assertEquals(0, transport.unsent());

            var done = new CompletableFuture<Void>();
            writer.write(OutboundBatch.of(ByteBuffer.wrap(new byte[3000]), ByteBuffer.wrap(new byte[500])), new io.zmux.carrier.PipeWriter.Completion() {
                @Override public void completed() { done.complete(null); }
                @Override public void failed(Throwable cause) { done.completeExceptionally(cause); }
            });
            while (held.isEmpty()) Thread.onSpinWait();
            assertEquals(3500, writer.unsent().orElseThrow());
            assertEquals(3500, transport.unsent(), "the transport a session takes the stream as reports the same count");
            assertEquals(3500, carrier.unsent().orElseThrow());
            assertTrue(!done.isDone());
            held.getFirst().setSuccess();
            done.get(5, TimeUnit.SECONDS);
            assertEquals(0, writer.unsent().orElseThrow());
            assertEquals(0, transport.unsent());
        } finally {
            group.shutdownGracefully(0, 0, TimeUnit.SECONDS).await(5, TimeUnit.SECONDS);
        }
    }
}
