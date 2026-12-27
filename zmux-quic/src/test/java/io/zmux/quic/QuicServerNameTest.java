package io.zmux.quic;

import static org.junit.jupiter.api.Assertions.*;

import io.netty.handler.codec.quic.QuicSslContextBuilder;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import io.zmux.Admission;
import io.zmux.EventLoops;
import io.zmux.ListenerConfig;
import io.zmux.RuntimeConfig;
import io.zmux.Zmux;
import io.zmux.ZmuxConfig;
import io.zmux.ZmuxListener;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.opentest4j.TestAbortedException;

/** The server name of a QUIC connection, for the admission and for the session configuration alike. */
@Timeout(60)
class QuicServerNameTest {
    private final LinkedBlockingQueue<String> admitted = new LinkedBlockingQueue<>(), configured = new LinkedBlockingQueue<>();

    private static QuicSslContextBuilder server() throws Exception {
        return QuicSslContextBuilder.forServer(io.zmux.nettytest.TestTls.kmf(), "changeit").applicationProtocols("qmux-02");
    }

    private ListenerConfig listening(ZmuxConfig config) {
        return ListenerConfig.builder().session(config)
                .admission(Admission.builder(1, Admission.Decider.immediate((info, prefix) -> {
                    admitted.add(info.serverName());
                    return Admission.Decision.accept(0);
                })).peekTimeout(Duration.ofSeconds(10)).build())
                .offerConfig(request -> {
                    configured.add(request.identity().info().serverName());
                    return config;
                }).build();
    }

    private void asked(String name) throws InterruptedException {
        assertEquals(name, admitted.poll(20, TimeUnit.SECONDS), "admission");
        assertEquals(name, configured.poll(20, TimeUnit.SECONDS), "session configuration");
    }

    private static void connect(QuicClient client, QuicServer server, ZmuxListener listener, ZmuxConfig config, String name) throws Exception {
        try (var session = client.connectAsync(server.address(), name, ConnectOptions.standalone(config)).get(10, TimeUnit.SECONDS);
             var accepted = listener.accept(Duration.ofSeconds(10))) {
            assertNotNull(session);
            assertNotNull(accepted);
        }
    }

    /** The test certificate has none of the names asked for. */
    private static QuicSslContextBuilder client() {
        return QuicSslContextBuilder.forClient().trustManager(InsecureTrustManagerFactory.INSTANCE).applicationProtocols("qmux-02");
    }

    @Test void aBoundServerReportsTheNameItsClientAsksFor() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            var options = QuicOptions.builder().serverNames(true).build();
            try (var listener = Zmux.listener(listening(config));
                 var server = new QuicServer(QuicTest.any(), server(), options, listener);
                 var client = new QuicClient(client(), options)) {
                for (String name : List.of("a.test", "b.test")) {
                    connect(client, server, listener, config, name);
                    asked(name);
                }
                connect(client, server, listener, config, "unqualified"); // no SNI goes out
                asked("");
            }
        }
    }

    /** A host's own mapping selects the context and is enough for the name. */
    @Test void aMappingOfTheHostReportsTheName() throws Exception {
        try (EventLoops loops = EventLoops.create(2)) {
            var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            var options = QuicOptions.defaults();
            var selected = server().earlyData(false).keylog(QuicExporter.KEYLOG).build();
            try (var listener = Zmux.listener(listening(config));
                 var server = new QuicServer(QuicTest.any(), server().sni(name -> selected), options, listener);
                 var client = new QuicClient(client(), options)) {
                connect(client, server, listener, config, "a.test");
                asked("a.test");
            }
        }
    }

    /** A client that resumes the session of one name and asks for another is the client of the name it asks for. */
    @Test void aResumedHandshakeHasTheNameItAsksFor() throws Exception {
        var help = openssl(null, "s_client", "-help");
        String usage = new String(help.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        Assumptions.assumeTrue(usage.contains("-quic"), "openssl without QUIC: a Netty client cannot ask for another name");
        var ticket = Files.createTempFile("session", ".pem");
        var output = Files.createTempFile("client", ".txt");
        try (EventLoops loops = EventLoops.create(1)) {
            var config = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build()).build();
            try (var listener = Zmux.listener(listening(config));
                 var server = new QuicServer(QuicTest.any(), server(), QuicOptions.builder().serverNames(true).build(), listener)) {
                String at = "127.0.0.1:" + server.address().getPort();
                String session;
                var first = openssl(output, "s_client", "-quic", "-alpn", "qmux-02", "-connect", at, "-servername", "a.test", "-sess_out", ticket.toString());
                try {
                    write(first);
                    asked("a.test");
                    session = await(ticket, "END SSL SESSION");
                } finally { first.destroyForcibly().waitFor(); }
                // The client rewrites its file for each ticket, and may have been stopped while doing so.
                Files.writeString(ticket, session);
                var second = openssl(output, "s_client", "-quic", "-alpn", "qmux-02", "-connect", at, "-servername", "b.test", "-sess_in", ticket.toString());
                try {
                    write(second);
                    asked("b.test");
                    await(output, "Reused, TLSv1.3");
                } finally { second.destroyForcibly().waitFor(); }
            }
        } finally {
            Files.deleteIfExists(ticket);
            Files.deleteIfExists(output);
        }
    }

    private static void write(Process client) throws java.io.IOException {
        client.getOutputStream().write("x\n".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        client.getOutputStream().flush();
    }

    /** The file's content once it holds the text; the client also prints the bytes the server sends. */
    private static String await(Path file, String text) throws Exception {
        long end = System.nanoTime() + 20_000_000_000L;
        for (;;) {
            var content = Files.readString(file, java.nio.charset.StandardCharsets.ISO_8859_1);
            if (content.contains(text)) return content;
            assertTrue(System.nanoTime() - end < 0, () -> "missing " + text);
            Thread.sleep(10);
        }
    }

    private static Process openssl(Path output, String... args) {
        var command = new ArrayList<>(List.of("openssl"));
        command.addAll(List.of(args));
        var process = new ProcessBuilder(command).redirectErrorStream(true);
        if (output != null) process.redirectOutput(output.toFile());
        try {
            return process.start();
        } catch (java.io.IOException missing) {
            throw new TestAbortedException("openssl is not installed", missing);
        }
    }
}
