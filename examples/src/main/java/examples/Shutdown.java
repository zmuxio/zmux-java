package examples;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.zmux.ListenerConfig;
import io.zmux.Role;
import io.zmux.SessionEvent;
import io.zmux.Zmux;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Drains an accepted request during graceful shutdown. */
public final class Shutdown {
    private Shutdown() {}

    @SuppressWarnings("SystemOut") // The command prints its result on standard output.
    static void main(String[] args) throws ExecutionException, InterruptedException, TimeoutException {
        var demo = new FutureTask<>(Shutdown::exchange);
        Thread.ofVirtual().start(demo);
        try {
            System.out.println(demo.get(10, TimeUnit.SECONDS));
        } finally {
            demo.cancel(true);
        }
    }

    private static String exchange() throws IOException, ExecutionException, InterruptedException {
        try (var listener = Zmux.listener(ListenerConfig.defaults())
                     .serve(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
             var client = Zmux.start(Zmux.dial(listener.localAddress()), Role.CLIENT);
             var server = listener.accept();
             var request = client.openBi()) {
            request.write("hello".getBytes(UTF_8));
            request.finish();

            try (var response = server.acceptBi()) {
                var draining = server.shutdownAsync(0, "");
                // GOAWAY confirms shutdown started while the accepted stream was still active.
                SessionEvent event;
                do event = client.nextEvent(); // Unrelated events are skipped.
                while (!(event instanceof SessionEvent.GoAwayReceived));
                response.write(response.readToEnd(64));
                response.finish();

                String reply = new String(request.readToEnd(64), UTF_8);
                draining.get();
                if (!reply.equals("hello")) {
                    throw new IOException("Incomplete reply");
                }
                return "drained " + reply;
            }
        }
    }
}
