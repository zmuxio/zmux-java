package examples;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.zmux.ListenerConfig;
import io.zmux.Role;
import io.zmux.Zmux;
import io.zmux.helper.Splice;
import io.zmux.helper.SpliceEnd;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Relays a request and its reply between two sessions. */
public final class Relay {
    private Relay() {}

    @SuppressWarnings("SystemOut") // The command prints its result on standard output.
    static void main(String[] args) throws ExecutionException, InterruptedException, TimeoutException {
        var demo = new FutureTask<>(Relay::exchange);
        Thread.ofVirtual().start(demo);
        try {
            System.out.println(demo.get(10, TimeUnit.SECONDS));
        } finally {
            demo.cancel(true);
        }
    }

    private static String exchange() throws IOException, ExecutionException, InterruptedException {
        try (var ingress = Zmux.listener(ListenerConfig.defaults())
                     .serve(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
             var egress = Zmux.listener(ListenerConfig.defaults())
                     .serve(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
             var client = Zmux.start(Zmux.dial(ingress.localAddress()), Role.CLIENT);
             var front = ingress.accept();
             var back = Zmux.start(Zmux.dial(egress.localAddress()), Role.CLIENT);
             var server = egress.accept();
             var request = client.openBi()) {
            request.write("hello".getBytes(UTF_8));
            request.finish();

            // Splice owns these two streams and forwards each FIN independently.
            var relay = Splice.splice(front.acceptBi(), back.openBi());
            try (var service = server.acceptBi()) {
                String input = new String(service.readToEnd(64), UTF_8);
                service.write(("service: " + input).getBytes(UTF_8));
                service.finish();
            }

            String reply = new String(request.readToEnd(64), UTF_8);
            var result = relay.get();
            if (!(result.aToB().end() instanceof SpliceEnd.Finished)
                    || !(result.bToA().end() instanceof SpliceEnd.Finished)
                    || !reply.equals("service: hello")) {
                throw new IOException("Relay did not finish cleanly");
            }
            return reply;
        }
    }
}
