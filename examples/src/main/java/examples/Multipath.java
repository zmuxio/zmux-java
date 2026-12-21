package examples;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.zmux.JoinHint;
import io.zmux.ListenerConfig;
import io.zmux.MultipathConfig;
import io.zmux.PipeAuth;
import io.zmux.Role;
import io.zmux.SessionEvent;
import io.zmux.Zmux;
import io.zmux.ZmuxConfig;
import io.zmux.ZmuxListener;
import io.zmux.ZmuxSession;
import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeIo;
import java.io.IOException;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Continues one transfer through failover and then resumes it after a total outage. */
public final class Multipath {
    private static final SecureRandom RANDOM = new SecureRandom();

    private Multipath() {}

    @SuppressWarnings("SystemOut") // The command prints its result on standard output.
    static void main(String[] args) throws ExecutionException, InterruptedException, TimeoutException {
        var demo = new FutureTask<>(Multipath::transfer);
        Thread.ofVirtual().start(demo);
        try {
            System.out.println(demo.get(10, TimeUnit.SECONDS));
        } finally {
            demo.cancel(true);
        }
    }

    private static String transfer() throws IOException {
        // This process owns both ends of every in-memory pipe.
        byte[] key = new byte[32];
        RANDOM.nextBytes(key);
        var config = ZmuxConfig.builder()
                .multipath(MultipathConfig.builder()
                        .steadyAttachments(2)
                        .pipeAuth(PipeAuth.builder().psk(key).endToEnd(true).build())
                        .resumeTimeout(Duration.ofSeconds(30))
                        .build())
                .build();
        try (var listener = Zmux.listener(ListenerConfig.of(config));
             var client = Zmux.start(dial(listener), Role.CLIENT, config);
             var server = listener.accept();
             var sender = client.openBi()) {
            var first = client.pipes().getFirst();
            var second = client.addPipe(dial(listener));
            int count = client.pipes().size();
            sender.write("before ".getBytes(UTF_8));

            try (var receiver = server.acceptBi()) {
                first.abort();
                sender.write("during ".getBytes(UTF_8));
                // Confirm progress over the surviving pipe before taking it down.
                byte[] prefix = receiver.inputStream().readNBytes("before during ".length());
                second.abort();
                awaitEvent(client, SessionEvent.SessionSuspended.class);
                awaitEvent(server, SessionEvent.SessionSuspended.class);

                client.addPipe(dial(listener));
                sender.write("after".getBytes(UTF_8));
                sender.finish();
                String result = new String(prefix, UTF_8) + new String(receiver.readToEnd(64), UTF_8);
                if (count != 2 || !result.equals("before during after")) {
                    throw new IOException("Transfer interrupted");
                }
                return count + " pipes" + System.lineSeparator() + result;
            }
        }
    }

    private static PipeIo dial(ZmuxListener listener) {
        var ends = MemoryPipe.pair(Framing.BYTE_STREAM);
        listener.adapter().handle(ends[1], JoinHint.inBand(null));
        return ends[0];
    }

    private static void awaitEvent(ZmuxSession session, Class<? extends SessionEvent> kind) throws IOException {
        SessionEvent event;
        do event = session.nextEvent(); // Unrelated events are skipped.
        while (!kind.isInstance(event));
    }
}
