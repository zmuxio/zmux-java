package examples;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.zmux.ListenerConfig;
import io.zmux.Role;
import io.zmux.Zmux;
import io.zmux.ZmuxConfig;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Sends a live reading without opening a stream. */
public final class Datagrams {
    private Datagrams() {}

    @SuppressWarnings("SystemOut") // The command prints its result on standard output.
    static void main(String[] args) throws ExecutionException, InterruptedException, TimeoutException {
        var demo = new FutureTask<>(Datagrams::exchange);
        Thread.ofVirtual().start(demo);
        try {
            System.out.println(demo.get(10, TimeUnit.SECONDS));
        } finally {
            demo.cancel(true);
        }
    }

    private static String exchange() throws IOException {
        var config = ZmuxConfig.builder().enableDatagrams(true).build();
        try (var listener = Zmux.listener(ListenerConfig.of(config))
                     .serve(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
             var client = Zmux.start(Zmux.dial(listener.localAddress()), Role.CLIENT, config);
             var server = listener.accept()) {
            // Queue admission does not guarantee delivery. The next reading can supersede this one.
            client.datagrams().trySendDatagram(ByteBuffer.wrap("temperature=21".getBytes(UTF_8)));
            String reading = new String(server.datagrams().receiveDatagram(), UTF_8);
            if (!reading.equals("temperature=21")) {
                throw new IOException("Unexpected reading");
            }
            return reading;
        }
    }
}
